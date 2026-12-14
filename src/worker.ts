export interface Env {
    HEALTH_INTERVAL_MS?: string;
    PROBE_TIMEOUT_MS?: string;
    UPSTREAM_TIMEOUT_MS?: string;
    SLOW_LATENCY_MS?: string;
    BUSY_CONNS_THRESHOLD?: string;
    FAILURE_THRESHOLD?: string;
    COOLDOWN_MS?: string;
    MAX_ATTEMPTS?: string;
    BACKEND_1_NAME?: string;
    BACKEND_1_URL?: string;
    BACKEND_1_WEIGHT?: string;
    BACKEND_1_HEALTH_PATH?: string;
    BACKEND_2_NAME?: string;
    BACKEND_2_URL?: string;
    BACKEND_2_WEIGHT?: string;
    BACKEND_2_HEALTH_PATH?: string;
    RATE_WINDOW_MS?: string;
    BURST_WINDOW_MS?: string;
    MAX_BURST_USER_NORMAL?: string;
    MAX_BURST_USER_LOAD?: string;
    MAX_USER_GLOBAL_NORMAL?: string;
    MAX_USER_GLOBAL_LOAD?: string;
    MAX_SAME_USER_API_NORMAL?: string;
    MAX_SAME_USER_API_LOAD?: string;
    MAX_IP_API_USERS_NORMAL?: string;
    MAX_IP_API_USERS_LOAD?: string;
    MAX_API_GLOBAL_NORMAL?: string;
    MAX_API_GLOBAL_LOAD?: string;
    LOAD_ACTIVE_CONNS?: string;
    LOAD_LATENCY_MS?: string;
    REPEAT_HAMMER_THRESHOLD?: string;
    BLOCK_DURATION_MS?: string;
    MAX_BLOCK_MS?: string;
    MAX_HEADER_BYTES?: string;
    MAX_TRACKED_KEYS?: string;
}

type BackendStatus = 'ok' | 'busy' | 'slow' | 'unhealthy' | 'down' | 'circuit-open';

interface BackendConfig {
    name: string;
    url: string;
    weight: number;
    healthPath: string;
}

interface BackendNode {
    config: BackendConfig;
    activeConns: number;
    totalRequests: number;
    failedRequests: number;
    lastLatencyMs: number;
    ewmaLatencyMs: number;
    consecutiveFailures: number;
    circuitOpenUntil: number;
    reachable: boolean;
    probeHealthy: boolean;
    lastCheckedAt: number;
    lastError: string | null;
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

class EdgeLoadBalancer {
    private readonly nodes: BackendNode[];
    private readonly healthIntervalMs: number;
    private readonly probeTimeoutMs: number;
    private readonly upstreamTimeoutMs: number;
    private readonly slowLatencyMs: number;
    private readonly busyConnsThreshold: number;
    private readonly failureThreshold: number;
    private readonly cooldownMs: number;
    private readonly maxAttempts: number;
    private readonly ewmaAlpha = 0.3;

    private readonly windowMs: number;
    private readonly burstWindowMs: number;
    private readonly maxBurstUserNormal: number;
    private readonly maxBurstUserLoad: number;
    private readonly maxUserGlobalNormal: number;
    private readonly maxUserGlobalLoad: number;
    private readonly maxSameUserApiNormal: number;
    private readonly maxSameUserApiLoad: number;
    private readonly maxIpApiUsersNormal: number;
    private readonly maxIpApiUsersLoad: number;
    private readonly maxApiGlobalNormal: number;
    private readonly maxApiGlobalLoad: number;
    private readonly loadActiveConns: number;
    private readonly loadLatencyMs: number;
    private readonly repeatHammerThreshold: number;
    private readonly baseBlockDurationMs: number;
    private readonly maxBlockDurationMs: number;
    private readonly maxHeaderBytes: number;
    private readonly maxTrackedKeys: number;

    private lastProbeSweepAt = 0;
    private probeInFlight: Promise<void> | null = null;
    private lastCleanupAt = 0;

    private readonly userBurst = new Map<string, WindowCounter>();
    private readonly userGlobal = new Map<string, WindowCounter>();
    private readonly userApi = new Map<string, WindowCounter>();
    private readonly ipApiUsers = new Map<string, { users: Set<string>; counter: WindowCounter }>();
    private readonly apiGlobal = new Map<string, WindowCounter>();
    private readonly userPenalties = new Map<string, PenaltyRecord>();
    private readonly userApiPenalties = new Map<string, PenaltyRecord>();

    constructor(env: Env) {
        this.healthIntervalMs = Number(env.HEALTH_INTERVAL_MS ?? 10_000);
        this.probeTimeoutMs = Number(env.PROBE_TIMEOUT_MS ?? 1500);
        this.upstreamTimeoutMs = Number(env.UPSTREAM_TIMEOUT_MS ?? 3500);
        this.slowLatencyMs = Number(env.SLOW_LATENCY_MS ?? 800);
        this.busyConnsThreshold = Number(env.BUSY_CONNS_THRESHOLD ?? 25);
        this.failureThreshold = Number(env.FAILURE_THRESHOLD ?? 3);
        this.cooldownMs = Number(env.COOLDOWN_MS ?? 15_000);
        this.maxAttempts = Number(env.MAX_ATTEMPTS ?? 2);

        this.windowMs = Number(env.RATE_WINDOW_MS ?? 60_000);
        this.burstWindowMs = Number(env.BURST_WINDOW_MS ?? 5_000);
        this.maxBurstUserNormal = Number(env.MAX_BURST_USER_NORMAL ?? 45);
        this.maxBurstUserLoad = Number(env.MAX_BURST_USER_LOAD ?? 15);
        this.maxUserGlobalNormal = Number(env.MAX_USER_GLOBAL_NORMAL ?? 300);
        this.maxUserGlobalLoad = Number(env.MAX_USER_GLOBAL_LOAD ?? 100);
        this.maxSameUserApiNormal = Number(env.MAX_SAME_USER_API_NORMAL ?? 120);
        this.maxSameUserApiLoad = Number(env.MAX_SAME_USER_API_LOAD ?? 35);
        this.maxIpApiUsersNormal = Number(env.MAX_IP_API_USERS_NORMAL ?? 250);
        this.maxIpApiUsersLoad = Number(env.MAX_IP_API_USERS_LOAD ?? 80);
        this.maxApiGlobalNormal = Number(env.MAX_API_GLOBAL_NORMAL ?? 1500);
        this.maxApiGlobalLoad = Number(env.MAX_API_GLOBAL_LOAD ?? 450);
        this.loadActiveConns = Number(env.LOAD_ACTIVE_CONNS ?? 20);
        this.loadLatencyMs = Number(env.LOAD_LATENCY_MS ?? 750);
        this.repeatHammerThreshold = Number(env.REPEAT_HAMMER_THRESHOLD ?? 3);
        this.baseBlockDurationMs = Number(env.BLOCK_DURATION_MS ?? 5 * 60_000);
        this.maxBlockDurationMs = Number(env.MAX_BLOCK_MS ?? 30 * 60_000);
        this.maxHeaderBytes = Number(env.MAX_HEADER_BYTES ?? 16_384);
        this.maxTrackedKeys = Number(env.MAX_TRACKED_KEYS ?? 50_000);

        const configs: BackendConfig[] = [
            {
                name: env.BACKEND_1_NAME ?? 'backend-1',
                url: env.BACKEND_1_URL ?? 'https://backend-1.example.com',
                weight: Number(env.BACKEND_1_WEIGHT ?? 60),
                healthPath: env.BACKEND_1_HEALTH_PATH ?? '/health',
            },
            {
                name: env.BACKEND_2_NAME ?? 'backend-2',
                url: env.BACKEND_2_URL ?? 'https://backend-2.example.com',
                weight: Number(env.BACKEND_2_WEIGHT ?? 40),
                healthPath: env.BACKEND_2_HEALTH_PATH ?? '/health',
            },
        ];

        this.nodes = configs.map((config) => ({
            config,
            activeConns: 0,
            totalRequests: 0,
            failedRequests: 0,
            lastLatencyMs: 0,
            ewmaLatencyMs: 0,
            consecutiveFailures: 0,
            circuitOpenUntil: 0,
            reachable: true,
            probeHealthy: true,
            lastCheckedAt: 0,
            lastError: null,
        }));
    }

    public maybeScheduleHealthCheck(ctx: ExecutionContext, now = Date.now()): void {
        if (now - this.lastProbeSweepAt < this.healthIntervalMs && this.lastProbeSweepAt !== 0) {
            return;
        }
        if (!this.probeInFlight) {
            this.lastProbeSweepAt = now;
            this.probeInFlight = Promise.all(this.nodes.map((n) => this.probeBackend(n)))
                .then(() => undefined)
                .finally(() => {
                    this.probeInFlight = null;
                });
        }
        ctx.waitUntil(this.probeInFlight);
    }

    private maybePrune(now: number): void {
        if (now - this.lastCleanupAt < 30_000) return;
        this.lastCleanupAt = now;
        const maxAge = Math.max(this.windowMs * 2, this.maxBlockDurationMs);

        const pruneMap = <T extends { lastSeen: number }>(map: Map<string, T>) => {
            for (const [k, v] of map.entries()) {
                if (now - v.lastSeen > maxAge) map.delete(k);
            }
            while (map.size > this.maxTrackedKeys) {
                const firstKey = map.keys().next().value;
                if (firstKey === undefined) break;
                map.delete(firstKey);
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

    private updateLatency(node: BackendNode, latencyMs: number): void {
        const safe = Math.max(0, latencyMs);
        node.lastLatencyMs = safe;
        node.ewmaLatencyMs =
            node.ewmaLatencyMs === 0 ? safe : Math.round(this.ewmaAlpha * safe + (1 - this.ewmaAlpha) * node.ewmaLatencyMs);
    }

    private isCircuitOpen(node: BackendNode, now = Date.now()): boolean {
        if (node.circuitOpenUntil === 0) return false;
        if (now >= node.circuitOpenUntil) {
            node.circuitOpenUntil = 0;
            node.consecutiveFailures = 0;
            return false;
        }
        return true;
    }

    private getBackendStatus(node: BackendNode, now = Date.now()): BackendStatus {
        if (this.isCircuitOpen(node, now)) return 'circuit-open';
        if (!node.reachable) return 'down';
        if (!node.probeHealthy || node.consecutiveFailures >= this.failureThreshold) return 'unhealthy';
        if (node.ewmaLatencyMs >= this.slowLatencyMs) return 'slow';
        if (node.activeConns >= this.busyConnsThreshold) return 'busy';
        return 'ok';
    }

    private getLoadSnapshot(now = Date.now()) {
        let totalActiveConns = 0;
        let maxEwmaLatencyMs = 0;
        let unhealthyBackends = 0;
        for (const n of this.nodes) {
            totalActiveConns += n.activeConns;
            if (n.ewmaLatencyMs > maxEwmaLatencyMs) maxEwmaLatencyMs = n.ewmaLatencyMs;
            const st = this.getBackendStatus(n, now);
            if (st === 'down' || st === 'unhealthy' || st === 'circuit-open') {
                unhealthyBackends += 1;
            }
        }
        const underLoad =
            totalActiveConns >= this.loadActiveConns ||
            maxEwmaLatencyMs >= this.loadLatencyMs ||
            unhealthyBackends > 0;
        return { totalActiveConns, maxEwmaLatencyMs, unhealthyBackends, underLoad };
    }

    private recordSuccess(node: BackendNode, latencyMs: number): void {
        node.totalRequests += 1;
        this.updateLatency(node, latencyMs);
        node.consecutiveFailures = 0;
        node.circuitOpenUntil = 0;
        node.reachable = true;
        node.probeHealthy = true;
        node.lastError = null;
    }

    private recordFailure(node: BackendNode, latencyMs: number, reason: string, isDown = false): void {
        node.totalRequests += 1;
        node.failedRequests += 1;
        this.updateLatency(node, latencyMs);
        node.consecutiveFailures += 1;
        node.lastError = reason;
        if (isDown) node.reachable = false;
        node.probeHealthy = false;
        if (node.consecutiveFailures >= this.failureThreshold) {
            node.circuitOpenUntil = Date.now() + this.cooldownMs;
        }
    }

    private rankBackends(now = Date.now()): BackendNode[] {
        const scored = this.nodes.map((node) => {
            const status = this.getBackendStatus(node, now);
            const weight = Math.max(node.config.weight, 1);
            const tier =
                status === 'ok'
                    ? 0
                    : status === 'busy'
                        ? 1
                        : status === 'slow'
                            ? 2
                            : status === 'unhealthy'
                                ? 3
                                : status === 'down'
                                    ? 4
                                    : 5;
            const score =
                tier * 1000 + node.activeConns / weight + node.ewmaLatencyMs / 100 + node.consecutiveFailures * 15;
            return { node, score };
        });
        scored.sort((a, b) => (a.score !== b.score ? a.score - b.score : Math.random() - 0.5));
        return scored.map((s) => s.node);
    }

    private async probeBackend(node: BackendNode): Promise<void> {
        const probeUrl = new URL(node.config.healthPath, node.config.url).toString();
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), this.probeTimeoutMs);
        const started = Date.now();
        try {
            const res = await fetch(probeUrl, { method: 'GET', signal: controller.signal });
            clearTimeout(timer);
            const elapsed = Date.now() - started;
            node.lastCheckedAt = Date.now();
            this.updateLatency(node, elapsed);
            node.reachable = true;
            if (res.ok) {
                node.probeHealthy = true;
                node.lastError = null;
                if (node.consecutiveFailures > 0 && !this.isCircuitOpen(node)) {
                    node.consecutiveFailures = Math.max(0, node.consecutiveFailures - 1);
                }
            } else {
                node.probeHealthy = false;
                node.consecutiveFailures += 1;
                node.lastError = `Health probe HTTP ${res.status}`;
                if (node.consecutiveFailures >= this.failureThreshold) {
                    node.circuitOpenUntil = Date.now() + this.cooldownMs;
                }
            }
        } catch (err) {
            clearTimeout(timer);
            const elapsed = Date.now() - started;
            node.lastCheckedAt = Date.now();
            this.updateLatency(node, elapsed);
            node.reachable = false;
            node.probeHealthy = false;
            node.consecutiveFailures += 1;
            node.lastError = `Probe error: ${(err as Error).message}`;
            if (node.consecutiveFailures >= this.failureThreshold) {
                node.circuitOpenUntil = Date.now() + this.cooldownMs;
            }
        }
    }

    private extractClientIp(req: Request): string {
        const cfIp = req.headers.get('cf-connecting-ip');
        if (cfIp && cfIp.trim()) return cfIp.trim();
        const xff = req.headers.get('x-forwarded-for');
        if (xff && xff.trim()) return xff.split(',')[0].trim();
        return 'unknown-ip';
    }

    private extractUserId(req: Request, ip: string): string {
        const explicitUser = req.headers.get('x-user-id');
        if (explicitUser && explicitUser.trim()) return explicitUser.trim();
        const auth = req.headers.get('authorization');
        if (auth && auth.trim()) return `auth:${auth.trim().slice(0, 48)}`;
        const cookie = req.headers.get('cookie');
        if (cookie && cookie.includes('session=')) {
            const match = cookie.match(/session=([^;\s]+)/);
            if (match?.[1]) return `sess:${match[1].slice(0, 32)}`;
        }
        return `anon:${ip}`;
    }

    private extractApiKey(req: Request): string {
        const url = new URL(req.url);
        return `${req.method.toUpperCase()}:${url.pathname || '/'}`;
    }

    private validateHeaders(req: Request): { ok: boolean; reason?: string } {
        let totalBytes = 0;
        req.headers.forEach((v, k) => {
            totalBytes += k.length + v.length;
        });
        if (totalBytes > this.maxHeaderBytes) {
            return { ok: false, reason: 'Request headers exceed maximum allowed size' };
        }
        return { ok: true };
    }

    private incrementWindow(map: Map<string, WindowCounter>, key: string, winMs: number, now: number): WindowCounter {
        let entry = map.get(key);
        if (!entry) {
            entry = { count: 0, windowStart: now, lastSeen: now };
            map.set(key, entry);
        }
        if (now - entry.windowStart >= winMs) {
            entry.count = 0;
            entry.windowStart = now;
        }
        entry.count += 1;
        entry.lastSeen = now;
        return entry;
    }

    private getPenalty(map: Map<string, PenaltyRecord>, key: string, now: number): PenaltyRecord {
        let rec = map.get(key);
        if (!rec) {
            rec = { violations: 0, hammerStrikes: 0, blockedUntil: 0, lastSeen: now };
            map.set(key, rec);
        }
        rec.lastSeen = now;
        return rec;
    }

    private applyBlock(rec: PenaltyRecord, now: number, underLoad: boolean): number {
        rec.violations += 1;
        rec.hammerStrikes += 1;
        const base = underLoad ? this.baseBlockDurationMs : Math.min(this.baseBlockDurationMs, 60_000);
        const mult =
            rec.hammerStrikes >= this.repeatHammerThreshold
                ? Math.pow(2, rec.hammerStrikes - this.repeatHammerThreshold + 1)
                : 1;
        const dur = Math.min(base * mult, this.maxBlockDurationMs);
        rec.blockedUntil = Math.max(rec.blockedUntil, now + dur);
        return Math.max(1, Math.ceil((rec.blockedUntil - now) / 1000));
    }

    private evaluateRequest(req: Request, now: number) {
        const clientIp = this.extractClientIp(req);
        const userId = this.extractUserId(req, clientIp);
        const apiKey = this.extractApiKey(req);
        const load = this.getLoadSnapshot(now);
        const underLoad = load.underLoad;

        const headerCheck = this.validateHeaders(req);
        if (!headerCheck.ok) {
            return {
                allowed: false as const,
                status: 400,
                message: headerCheck.reason ?? 'Invalid headers',
                clientIp,
                userId,
                apiKey,
                underLoad,
                rule: 'header-validation',
                headers: { 'x-lb-rule': 'header-validation', 'x-lb-under-load': String(underLoad) },
            };
        }

        const uPen = this.getPenalty(this.userPenalties, userId, now);
        if (uPen.blockedUntil > now) {
            const retryAfterSec = Math.max(1, Math.ceil((uPen.blockedUntil - now) / 1000));
            return {
                allowed: false as const,
                status: 429,
                message: 'User profile temporarily throttled due to heavy load and repeated requests',
                retryAfterSec,
                clientIp,
                userId,
                apiKey,
                underLoad,
                rule: 'user-profile-blocked',
                headers: {
                    'retry-after': String(retryAfterSec),
                    'x-lb-rule': 'user-profile-blocked',
                    'x-lb-under-load': String(underLoad),
                },
            };
        }

        const userApiKey = `${userId}::${apiKey}`;
        const uaPen = this.getPenalty(this.userApiPenalties, userApiKey, now);
        if (uaPen.blockedUntil > now) {
            const retryAfterSec = Math.max(1, Math.ceil((uaPen.blockedUntil - now) / 1000));
            return {
                allowed: false as const,
                status: 429,
                message: 'Repeated calls to this API by this user are temporarily throttled',
                retryAfterSec,
                clientIp,
                userId,
                apiKey,
                underLoad,
                rule: 'same-user-same-api-blocked',
                headers: {
                    'retry-after': String(retryAfterSec),
                    'x-lb-rule': 'same-user-same-api-blocked',
                    'x-lb-under-load': String(underLoad),
                },
            };
        }

        const burstLimit = underLoad ? this.maxBurstUserLoad : this.maxBurstUserNormal;
        const userGlobalLimit = underLoad ? this.maxUserGlobalLoad : this.maxUserGlobalNormal;
        const sameUserApiLimit = underLoad ? this.maxSameUserApiLoad : this.maxSameUserApiNormal;
        const sameIpApiUsersLimit = underLoad ? this.maxIpApiUsersLoad : this.maxIpApiUsersNormal;
        const apiGlobalLimit = underLoad ? this.maxApiGlobalLoad : this.maxApiGlobalNormal;

        if (this.incrementWindow(this.userBurst, userId, this.burstWindowMs, now).count > burstLimit) {
            const retryAfterSec = this.applyBlock(uPen, now, underLoad);
            return {
                allowed: false as const,
                status: 429,
                message: underLoad ? 'Server under load: user burst rate limit exceeded' : 'User burst threshold exceeded',
                retryAfterSec,
                clientIp,
                userId,
                apiKey,
                underLoad,
                rule: 'user-burst-limit',
                headers: { 'retry-after': String(retryAfterSec), 'x-lb-rule': 'user-burst-limit' },
            };
        }

        if (this.incrementWindow(this.userGlobal, userId, this.windowMs, now).count > userGlobalLimit) {
            const retryAfterSec = this.applyBlock(uPen, now, underLoad);
            return {
                allowed: false as const,
                status: 429,
                message: 'User profile request limit exceeded for current window',
                retryAfterSec,
                clientIp,
                userId,
                apiKey,
                underLoad,
                rule: 'user-global-limit',
                headers: { 'retry-after': String(retryAfterSec), 'x-lb-rule': 'user-global-limit' },
            };
        }

        const uApi = this.incrementWindow(this.userApi, userApiKey, this.windowMs, now);
        if (uApi.count > sameUserApiLimit) {
            const retryAfterSec = this.applyBlock(uaPen, now, underLoad);
            if (underLoad && uaPen.hammerStrikes >= this.repeatHammerThreshold) {
                this.applyBlock(uPen, now, underLoad);
            }
            return {
                allowed: false as const,
                status: 429,
                message: 'Repeated calls to same API by same user exceeded limit',
                retryAfterSec,
                clientIp,
                userId,
                apiKey,
                underLoad,
                rule: 'same-user-same-api-limit',
                headers: { 'retry-after': String(retryAfterSec), 'x-lb-rule': 'same-user-same-api-limit' },
            };
        }

        const ipApiKey = `${clientIp}::${apiKey}`;
        let ipApiEntry = this.ipApiUsers.get(ipApiKey);
        if (!ipApiEntry) {
            ipApiEntry = { users: new Set<string>(), counter: { count: 0, windowStart: now, lastSeen: now } };
            this.ipApiUsers.set(ipApiKey, ipApiEntry);
        }
        ipApiEntry.users.add(userId);
        if (now - ipApiEntry.counter.windowStart >= this.windowMs) {
            ipApiEntry.counter.count = 0;
            ipApiEntry.counter.windowStart = now;
        }
        ipApiEntry.counter.count += 1;
        ipApiEntry.counter.lastSeen = now;

        if (ipApiEntry.counter.count > sameIpApiUsersLimit) {
            const retryAfterSec = Math.max(1, Math.ceil((ipApiEntry.counter.windowStart + this.windowMs - now) / 1000));
            return {
                allowed: false as const,
                status: 429,
                message: `Rate limit exceeded for same IP and API across ${ipApiEntry.users.size} users`,
                retryAfterSec,
                clientIp,
                userId,
                apiKey,
                underLoad,
                rule: 'same-ip-same-api-multi-user',
                headers: { 'retry-after': String(retryAfterSec), 'x-lb-rule': 'same-ip-same-api-multi-user' },
            };
        }

        const aGlobal = this.incrementWindow(this.apiGlobal, apiKey, this.windowMs, now);
        if (aGlobal.count > apiGlobalLimit) {
            const retryAfterSec = Math.max(1, Math.ceil((aGlobal.windowStart + this.windowMs - now) / 1000));
            return {
                allowed: false as const,
                status: 429,
                message: 'API endpoint is under heavy load; retry after backoff',
                retryAfterSec,
                clientIp,
                userId,
                apiKey,
                underLoad,
                rule: 'api-global-limit',
                headers: { 'retry-after': String(retryAfterSec), 'x-lb-rule': 'api-global-limit' },
            };
        }

        return {
            allowed: true as const,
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

    public getStats(now = Date.now()) {
        return {
            load: this.getLoadSnapshot(now),
            backends: this.nodes.map((n) => {
                const status = this.getBackendStatus(n, now);
                return {
                    name: n.config.name,
                    url: n.config.url,
                    weight: n.config.weight,
                    status,
                    reachable: n.reachable,
                    healthy: status === 'ok' || status === 'busy' || status === 'slow',
                    activeConns: n.activeConns,
                    totalRequests: n.totalRequests,
                    failedRequests: n.failedRequests,
                    lastLatencyMs: n.lastLatencyMs,
                    ewmaLatencyMs: n.ewmaLatencyMs,
                    consecutiveFailures: n.consecutiveFailures,
                    circuitOpenRemainingMs: this.isCircuitOpen(n, now) ? Math.max(0, n.circuitOpenUntil - now) : 0,
                    lastCheckedAt: n.lastCheckedAt,
                    lastError: n.lastError,
                };
            }),
        };
    }

    public async handle(req: Request, ctx: ExecutionContext): Promise<Response> {
        const now = Date.now();
        this.maybePrune(now);
        this.maybeScheduleHealthCheck(ctx, now);

        const url = new URL(req.url);
        if (req.method === 'GET' && url.pathname === '/health') {
            return Response.json({ status: 'ok', runtime: 'cloudflare-worker' }, { headers: { 'cache-control': 'no-store' } });
        }
        if (req.method === 'GET' && url.pathname === '/stats') {
            return Response.json(this.getStats(now), { headers: { 'cache-control': 'no-store' } });
        }

        const decision = this.evaluateRequest(req, now);
        if (!decision.allowed) {
            return Response.json(
                {
                    error: decision.message,
                    rule: decision.rule,
                    underLoad: decision.underLoad,
                    clientIp: decision.clientIp,
                    userId: decision.userId,
                    api: decision.apiKey,
                    retryAfterSec: decision.retryAfterSec,
                },
                { status: decision.status, headers: decision.headers }
            );
        }

        const isSafeMethod = req.method === 'GET' || req.method === 'HEAD' || req.method === 'OPTIONS';
        const bodyBuf = !isSafeMethod ? await req.arrayBuffer() : undefined;
        const candidates = this.rankBackends(now).slice(0, this.maxAttempts);

        let lastReason = 'No upstream attempts succeeded';
        for (let i = 0; i < candidates.length; i += 1) {
            const node = candidates[i];
            const targetUrl = new URL(url.pathname + url.search, node.config.url).toString();
            const headers = new Headers(req.headers);
            headers.delete('host');
            headers.set('x-forwarded-for', decision.clientIp);
            headers.set('x-lb-user-id', decision.userId);
            headers.set('x-lb-under-load', String(decision.underLoad));

            const controller = new AbortController();
            const timer = setTimeout(() => controller.abort(), this.upstreamTimeoutMs);
            node.activeConns += 1;
            const started = Date.now();

            try {
                const upstreamRes = await fetch(targetUrl, {
                    method: req.method,
                    headers,
                    body: !isSafeMethod && bodyBuf && bodyBuf.byteLength > 0 ? bodyBuf : undefined,
                    redirect: 'manual',
                    signal: controller.signal,
                });

                clearTimeout(timer);
                const elapsed = Date.now() - started;
                node.activeConns = Math.max(0, node.activeConns - 1);

                if (upstreamRes.status >= 500) {
                    this.recordFailure(node, elapsed, `HTTP ${upstreamRes.status}`, false);
                    lastReason = `${node.config.name} responded with HTTP ${upstreamRes.status}`;
                    if (!isSafeMethod) break;
                    continue;
                }

                this.recordSuccess(node, elapsed);
                const outHeaders = new Headers(upstreamRes.headers);
                for (const [k, v] of Object.entries(decision.headers)) {
                    outHeaders.set(k, v);
                }
                outHeaders.set('x-served-by', node.config.name);

                return new Response(upstreamRes.body, {
                    status: upstreamRes.status,
                    statusText: upstreamRes.statusText,
                    headers: outHeaders,
                });
            } catch (err) {
                clearTimeout(timer);
                const elapsed = Date.now() - started;
                node.activeConns = Math.max(0, node.activeConns - 1);
                const msg = (err as Error).message;
                this.recordFailure(node, elapsed, msg, true);
                lastReason = `${node.config.name} error: ${msg}`;
                if (!isSafeMethod) break;
            }
        }

        return Response.json(
            { error: 'All backends unavailable', reason: lastReason },
            { status: 503, headers: { ...decision.headers, 'cache-control': 'no-store' } }
        );
    }
}

let cachedBalancer: EdgeLoadBalancer | null = null;

export default {
    async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
        if (!cachedBalancer) {
            cachedBalancer = new EdgeLoadBalancer(env);
        }
        return cachedBalancer.handle(request, ctx);
    },
};