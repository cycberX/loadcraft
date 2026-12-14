import type { IncomingMessage } from 'node:http';

export interface MiddlewareConfig {
  windowMs: number;
  burstWindowMs: number;
  maxBurstPerUserNormal: number;
  maxBurstPerUserUnderLoad: number;
  maxUserGlobalNormal: number;
  maxUserGlobalUnderLoad: number;
  maxSameUserSameApiNormal: number;
  maxSameUserSameApiUnderLoad: number;
  maxSameIpSameApiMultiUserNormal: number;
  maxSameIpSameApiMultiUserUnderLoad: number;
  maxApiGlobalNormal: number;
  maxApiGlobalUnderLoad: number;
  loadActiveConnsThreshold: number;
  loadLatencyMsThreshold: number;
  repeatHammerThreshold: number;
  baseBlockDurationMs: number;
  maxBlockDurationMs: number;
  maxHeaderBytes: number;
  maxTrackedKeys: number;
}

export interface ServerLoadSnapshot {
  totalActiveConns: number;
  maxEwmaLatencyMs: number;
  unhealthyBackends: number;
}

export interface MiddlewareDecision {
  allowed: boolean;
  status: number;
  message: string;
  retryAfterSec?: number;
  clientIp: string;
  userId: string;
  apiKey: string;
  ruleTriggered?: string;
  underLoad: boolean;
  headers: Record<string, string>;
}

interface WindowCounter {
  count: number;
  windowStart: number;
  lastSeen: number;
}

interface PenaltyRecord {
  violations: number;
  hammerStrikes: number;
  blockedUntil: number;
  lastSeen: number;
}

export const DEFAULT_MIDDLEWARE_CONFIG: MiddlewareConfig = {
  windowMs: Number(process.env.RATE_WINDOW_MS ?? 60_000),
  burstWindowMs: Number(process.env.BURST_WINDOW_MS ?? 5_000),
  // Generous normal limits so 2nd/normal requests never get blocked prematurely
  maxBurstPerUserNormal: Number(process.env.MAX_BURST_USER_NORMAL ?? 45),
  maxBurstPerUserUnderLoad: Number(process.env.MAX_BURST_USER_LOAD ?? 15),
  maxUserGlobalNormal: Number(process.env.MAX_USER_GLOBAL_NORMAL ?? 300),
  maxUserGlobalUnderLoad: Number(process.env.MAX_USER_GLOBAL_LOAD ?? 100),
  maxSameUserSameApiNormal: Number(process.env.MAX_SAME_USER_API_NORMAL ?? 120),
  maxSameUserSameApiUnderLoad: Number(process.env.MAX_SAME_USER_API_LOAD ?? 35),
  maxSameIpSameApiMultiUserNormal: Number(process.env.MAX_IP_API_USERS_NORMAL ?? 250),
  maxSameIpSameApiMultiUserUnderLoad: Number(process.env.MAX_IP_API_USERS_LOAD ?? 80),
  maxApiGlobalNormal: Number(process.env.MAX_API_GLOBAL_NORMAL ?? 1500),
  maxApiGlobalUnderLoad: Number(process.env.MAX_API_GLOBAL_LOAD ?? 450),
  // Thresholds defining when the server/backends are actually under load
  loadActiveConnsThreshold: Number(process.env.LOAD_ACTIVE_CONNS ?? 20),
  loadLatencyMsThreshold: Number(process.env.LOAD_LATENCY_MS ?? 750),
  repeatHammerThreshold: Number(process.env.REPEAT_HAMMER_THRESHOLD ?? 3),
  baseBlockDurationMs: Number(process.env.BLOCK_DURATION_MS ?? 5 * 60_000),
  maxBlockDurationMs: Number(process.env.MAX_BLOCK_MS ?? 30 * 60_000),
  maxHeaderBytes: Number(process.env.MAX_HEADER_BYTES ?? 16_384),
  maxTrackedKeys: Number(process.env.MAX_TRACKED_KEYS ?? 50_000),
};

export class TrafficMiddleware {
  private readonly cfg: MiddlewareConfig;
  private readonly userBurst = new Map<string, WindowCounter>();
  private readonly userGlobal = new Map<string, WindowCounter>();
  private readonly userApi = new Map<string, WindowCounter>();
  private readonly ipApiUsers = new Map<string, { users: Set<string>; counter: WindowCounter }>();
  private readonly apiGlobal = new Map<string, WindowCounter>();
  private readonly userPenalties = new Map<string, PenaltyRecord>();
  private readonly userApiPenalties = new Map<string, PenaltyRecord>();
  private readonly cleanupTimer: NodeJS.Timeout;

  constructor(cfg: MiddlewareConfig = DEFAULT_MIDDLEWARE_CONFIG) {
    this.cfg = cfg;
    this.cleanupTimer = setInterval(() => this.pruneStaleEntries(), 30_000);
    this.cleanupTimer.unref();
  }

  public destroy(): void {
    clearInterval(this.cleanupTimer);
  }

  public isServerUnderLoad(load?: ServerLoadSnapshot): boolean {
    if (!load) return false;
    return (
      load.totalActiveConns >= this.cfg.loadActiveConnsThreshold ||
      load.maxEwmaLatencyMs >= this.cfg.loadLatencyMsThreshold ||
      load.unhealthyBackends > 0
    );
  }

  private pruneStaleEntries(): void {
    const now = Date.now();
    const maxAge = Math.max(this.cfg.windowMs * 2, this.cfg.maxBlockDurationMs);

    const pruneMap = <T extends { lastSeen: number }>(map: Map<string, T>) => {
      for (const [k, v] of map.entries()) {
        if (now - v.lastSeen > maxAge) map.delete(k);
      }
      while (map.size > this.cfg.maxTrackedKeys) {
        const oldestKey = map.keys().next().value;
        if (oldestKey === undefined) break;
        map.delete(oldestKey);
      }
    };

    pruneMap(this.userBurst);
    pruneMap(this.userGlobal);
    pruneMap(this.userApi);
    pruneMap(this.userPenalties);
    pruneMap(this.userApiPenalties);

    for (const [k, v] of this.ipApiUsers.entries()) {
      if (now - v.counter.lastSeen > maxAge) this.ipApiUsers.delete(k);
    }
    for (const [k, v] of this.apiGlobal.entries()) {
      if (now - v.lastSeen > maxAge) this.apiGlobal.delete(k);
    }
  }

  private extractClientIp(req: IncomingMessage): string {
    const xff = req.headers['x-forwarded-for'];
    if (typeof xff === 'string' && xff.trim().length > 0) {
      return xff.split(',')[0].trim();
    }
    const realIp = req.headers['x-real-ip'];
    if (typeof realIp === 'string' && realIp.trim().length > 0) {
      return realIp.trim();
    }
    return req.socket.remoteAddress ?? 'unknown-ip';
  }

  private extractUserId(req: IncomingMessage): string {
    const explicitUser = req.headers['x-user-id'];
    if (typeof explicitUser === 'string' && explicitUser.trim().length > 0) {
      return explicitUser.trim();
    }
    const auth = req.headers['authorization'];
    if (typeof auth === 'string' && auth.trim().length > 0) {
      return `auth:${auth.trim().slice(0, 48)}`;
    }
    const cookie = req.headers['cookie'];
    if (typeof cookie === 'string' && cookie.includes('session=')) {
      const match = cookie.match(/session=([^;\s]+)/);
      if (match?.[1]) return `sess:${match[1].slice(0, 32)}`;
    }
    return `anon:${this.extractClientIp(req)}`;
  }

  private extractApiKey(req: IncomingMessage): string {
    const rawUrl = req.url ?? '/';
    const pathname = rawUrl.split('?')[0] || '/';
    const method = (req.method ?? 'GET').toUpperCase();
    return `${method}:${pathname}`;
  }

  private validateHeaders(req: IncomingMessage): { ok: boolean; reason?: string } {
    let totalBytes = 0;
    for (const [k, v] of Object.entries(req.headers)) {
      if (v === undefined) continue;
      const valStr = Array.isArray(v) ? v.join(', ') : v;
      totalBytes += Buffer.byteLength(k) + Buffer.byteLength(valStr);
      if (totalBytes > this.cfg.maxHeaderBytes) {
        return { ok: false, reason: 'Request headers exceed maximum allowed size' };
      }
    }

    const contentLenHeader = req.headers['content-length'];
    if (typeof contentLenHeader === 'string' && contentLenHeader.length > 0) {
      const parsed = Number(contentLenHeader);
      if (!Number.isFinite(parsed) || parsed < 0) {
        return { ok: false, reason: 'Invalid Content-Length header' };
      }
    }

    return { ok: true };
  }

  private incrementWindow(
    map: Map<string, WindowCounter>,
    key: string,
    windowMs: number,
    now: number
  ): WindowCounter {
    let entry = map.get(key);
    if (!entry) {
      entry = { count: 0, windowStart: now, lastSeen: now };
      map.set(key, entry);
    }
    if (now - entry.windowStart >= windowMs) {
      entry.count = 0;
      entry.windowStart = now;
    }
    entry.count += 1;
    entry.lastSeen = now;
    return entry;
  }

  private getOrCreatePenalty(map: Map<string, PenaltyRecord>, key: string, now: number): PenaltyRecord {
    let rec = map.get(key);
    if (!rec) {
      rec = { violations: 0, hammerStrikes: 0, blockedUntil: 0, lastSeen: now };
      map.set(key, rec);
    }
    rec.lastSeen = now;
    return rec;
  }

  private applyEscalatingBlock(rec: PenaltyRecord, now: number, underLoad: boolean): number {
    rec.violations += 1;
    rec.hammerStrikes += 1;
    const base = underLoad ? this.cfg.baseBlockDurationMs : Math.min(this.cfg.baseBlockDurationMs, 60_000);
    const multiplier =
      rec.hammerStrikes >= this.cfg.repeatHammerThreshold
        ? Math.pow(2, rec.hammerStrikes - this.cfg.repeatHammerThreshold + 1)
        : 1;
    const duration = Math.min(base * multiplier, this.cfg.maxBlockDurationMs);
    rec.blockedUntil = Math.max(rec.blockedUntil, now + duration);
    return Math.max(1, Math.ceil((rec.blockedUntil - now) / 1000));
  }

  private deny(
    status: number,
    message: string,
    clientIp: string,
    userId: string,
    apiKey: string,
    ruleTriggered: string,
    underLoad: boolean,
    retryAfterSec?: number,
    extraHeaders: Record<string, string> = {}
  ): MiddlewareDecision {
    const headers: Record<string, string> = {
      'x-lb-rule': ruleTriggered,
      'x-lb-user-id': userId,
      'x-lb-api': apiKey,
      'x-lb-under-load': String(underLoad),
      ...extraHeaders,
    };
    if (retryAfterSec !== undefined) {
      headers['retry-after'] = String(retryAfterSec);
    }
    return {
      allowed: false,
      status,
      message,
      retryAfterSec,
      clientIp,
      userId,
      apiKey,
      ruleTriggered,
      underLoad,
      headers,
    };
  }

  public evaluate(req: IncomingMessage, load?: ServerLoadSnapshot): MiddlewareDecision {
    const now = Date.now();
    const clientIp = this.extractClientIp(req);
    const userId = this.extractUserId(req);
    const apiKey = this.extractApiKey(req);
    const underLoad = this.isServerUnderLoad(load);

    const headerCheck = this.validateHeaders(req);
    if (!headerCheck.ok) {
      return this.deny(
        400,
        headerCheck.reason ?? 'Invalid headers',
        clientIp,
        userId,
        apiKey,
        'header-validation',
        underLoad
      );
    }

    const userPenalty = this.getOrCreatePenalty(this.userPenalties, userId, now);
    if (userPenalty.blockedUntil > now) {
      const retryAfterSec = Math.max(1, Math.ceil((userPenalty.blockedUntil - now) / 1000));
      return this.deny(
        429,
        'User profile temporarily throttled due to heavy load and repeated requests',
        clientIp,
        userId,
        apiKey,
        'user-profile-blocked',
        underLoad,
        retryAfterSec,
        { 'x-lb-strikes': String(userPenalty.hammerStrikes) }
      );
    }

    const userApiKey = `${userId}::${apiKey}`;
    const userApiPenalty = this.getOrCreatePenalty(this.userApiPenalties, userApiKey, now);
    if (userApiPenalty.blockedUntil > now) {
      const retryAfterSec = Math.max(1, Math.ceil((userApiPenalty.blockedUntil - now) / 1000));
      return this.deny(
        429,
        'Repeated calls to this API by this user are temporarily throttled',
        clientIp,
        userId,
        apiKey,
        'same-user-same-api-blocked',
        underLoad,
        retryAfterSec,
        { 'x-lb-strikes': String(userApiPenalty.hammerStrikes) }
      );
    }

    const burstLimit = underLoad ? this.cfg.maxBurstPerUserUnderLoad : this.cfg.maxBurstPerUserNormal;
    const userGlobalLimit = underLoad ? this.cfg.maxUserGlobalUnderLoad : this.cfg.maxUserGlobalNormal;
    const sameUserApiLimit = underLoad ? this.cfg.maxSameUserSameApiUnderLoad : this.cfg.maxSameUserSameApiNormal;
    const sameIpApiUsersLimit = underLoad
      ? this.cfg.maxSameIpSameApiMultiUserUnderLoad
      : this.cfg.maxSameIpSameApiMultiUserNormal;
    const apiGlobalLimit = underLoad ? this.cfg.maxApiGlobalUnderLoad : this.cfg.maxApiGlobalNormal;

    const burst = this.incrementWindow(this.userBurst, userId, this.cfg.burstWindowMs, now);
    if (burst.count > burstLimit) {
      const retryAfterSec = this.applyEscalatingBlock(userPenalty, now, underLoad);
      return this.deny(
        429,
        underLoad
          ? 'Server under load: user burst rate limit exceeded'
          : 'User burst flood threshold exceeded',
        clientIp,
        userId,
        apiKey,
        'user-burst-limit',
        underLoad,
        retryAfterSec
      );
    }

    const uGlobal = this.incrementWindow(this.userGlobal, userId, this.cfg.windowMs, now);
    if (uGlobal.count > userGlobalLimit) {
      const retryAfterSec = this.applyEscalatingBlock(userPenalty, now, underLoad);
      return this.deny(
        429,
        'User profile request limit exceeded for current window',
        clientIp,
        userId,
        apiKey,
        'user-global-limit',
        underLoad,
        retryAfterSec
      );
    }

    const uApi = this.incrementWindow(this.userApi, userApiKey, this.cfg.windowMs, now);
    if (uApi.count > sameUserApiLimit) {
      const retryAfterSec = this.applyEscalatingBlock(userApiPenalty, now, underLoad);
      if (underLoad && userApiPenalty.hammerStrikes >= this.cfg.repeatHammerThreshold) {
        this.applyEscalatingBlock(userPenalty, now, underLoad);
      }
      return this.deny(
        429,
        'Repeated calls to same API by same user exceeded limit',
        clientIp,
        userId,
        apiKey,
        'same-user-same-api-limit',
        underLoad,
        retryAfterSec
      );
    }

    const ipApiKey = `${clientIp}::${apiKey}`;
    let ipApiEntry = this.ipApiUsers.get(ipApiKey);
    if (!ipApiEntry) {
      ipApiEntry = {
        users: new Set<string>(),
        counter: { count: 0, windowStart: now, lastSeen: now },
      };
      this.ipApiUsers.set(ipApiKey, ipApiEntry);
    }
    ipApiEntry.users.add(userId);
    if (now - ipApiEntry.counter.windowStart >= this.cfg.windowMs) {
      ipApiEntry.counter.count = 0;
      ipApiEntry.counter.windowStart = now;
    }
    ipApiEntry.counter.count += 1;
    ipApiEntry.counter.lastSeen = now;

    if (ipApiEntry.counter.count > sameIpApiUsersLimit) {
      const retryAfterSec = Math.max(
        1,
        Math.ceil((ipApiEntry.counter.windowStart + this.cfg.windowMs - now) / 1000)
      );
      return this.deny(
        429,
        `Rate limit exceeded for same IP and API across ${ipApiEntry.users.size} users`,
        clientIp,
        userId,
        apiKey,
        'same-ip-same-api-multi-user',
        underLoad,
        retryAfterSec,
        { 'x-lb-distinct-users': String(ipApiEntry.users.size) }
      );
    }

    const aGlobal = this.incrementWindow(this.apiGlobal, apiKey, this.cfg.windowMs, now);
    if (aGlobal.count > apiGlobalLimit) {
      const retryAfterSec = Math.max(1, Math.ceil((aGlobal.windowStart + this.cfg.windowMs - now) / 1000));
      return this.deny(
        429,
        'API endpoint is under heavy load; retry after backoff',
        clientIp,
        userId,
        apiKey,
        'api-global-limit',
        underLoad,
        retryAfterSec
      );
    }

    return {
      allowed: true,
      status: 200,
      message: 'OK',
      clientIp,
      userId,
      apiKey,
      underLoad,
      headers: {
        'x-lb-client-ip': clientIp,
        'x-lb-user-id': userId,
        'x-lb-api': apiKey,
        'x-lb-under-load': String(underLoad),
        'x-lb-ip-api-users': String(ipApiEntry.users.size),
        'x-lb-user-api-count': String(uApi.count),
      },
    };
  }

  public getSnapshot(load?: ServerLoadSnapshot) {
    const now = Date.now();
    const blockedProfiles: Array<{ userId: string; remainingSec: number; strikes: number }> = [];
    for (const [userId, rec] of this.userPenalties.entries()) {
      if (rec.blockedUntil > now) {
        blockedProfiles.push({
          userId,
          remainingSec: Math.ceil((rec.blockedUntil - now) / 1000),
          strikes: rec.hammerStrikes,
        });
      }
    }

    const blockedUserApis: Array<{ key: string; remainingSec: number; strikes: number }> = [];
    for (const [key, rec] of this.userApiPenalties.entries()) {
      if (rec.blockedUntil > now) {
        blockedUserApis.push({
          key,
          remainingSec: Math.ceil((rec.blockedUntil - now) / 1000),
          strikes: rec.hammerStrikes,
        });
      }
    }

    return {
      underLoad: this.isServerUnderLoad(load),
      activeBlockedProfiles: blockedProfiles.length,
      activeBlockedUserApis: blockedUserApis.length,
      blockedProfiles,
      blockedUserApis,
      trackedUsers: this.userGlobal.size,
      trackedApis: this.apiGlobal.size,
    };
  }
}