import http, { type IncomingMessage, type ServerResponse } from 'node:http';
import net from 'node:net';
import { Readable } from 'node:stream';
import tls from 'node:tls';
import { TrafficMiddleware, type ServerLoadSnapshot } from './middleware.ts';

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

const PORT = Number(process.env.PORT ?? 3000);
const HEALTH_INTERVAL_MS = Number(process.env.HEALTH_INTERVAL_MS ?? 10_000);
const PROBE_TIMEOUT_MS = Number(process.env.PROBE_TIMEOUT_MS ?? 1500);
const UPSTREAM_TIMEOUT_MS = Number(process.env.UPSTREAM_TIMEOUT_MS ?? 3500);
const SLOW_LATENCY_MS = Number(process.env.SLOW_LATENCY_MS ?? 800);
const BUSY_CONNS_THRESHOLD = Number(process.env.BUSY_CONNS_THRESHOLD ?? 25);
const FAILURE_THRESHOLD = Number(process.env.FAILURE_THRESHOLD ?? 3);
const COOLDOWN_MS = Number(process.env.COOLDOWN_MS ?? 15_000);
const MAX_ATTEMPTS = Number(process.env.MAX_ATTEMPTS ?? 3);
const EWMA_ALPHA = 0.3;

function parseBackends(): BackendConfig[] {
  if (process.env.BACKENDS_JSON && process.env.BACKENDS_JSON.trim().length > 0) {
    const parsed = JSON.parse(process.env.BACKENDS_JSON) as Array<Partial<BackendConfig>>;
    if (!Array.isArray(parsed) || parsed.length === 0) {
      throw new Error('BACKENDS_JSON must be a non-empty JSON array');
    }
    return parsed.map((item, idx) => {
      if (!item.url || typeof item.url !== 'string') {
        throw new Error(`BACKENDS_JSON[${idx}] is missing a valid url`);
      }
      return {
        name: item.name && item.name.trim().length > 0 ? item.name.trim() : `backend-${idx + 1}`,
        url: item.url.trim(),
        weight: typeof item.weight === 'number' && Number.isFinite(item.weight) ? item.weight : 50,
        healthPath:
          item.healthPath && item.healthPath.trim().length > 0 ? item.healthPath.trim() : '/health',
      };
    });
  }

  if (process.env.BACKEND_URLS && process.env.BACKEND_URLS.trim().length > 0) {
    const urls = process.env.BACKEND_URLS.split(',')
      .map((u) => u.trim())
      .filter(Boolean);
    const weights = (process.env.BACKEND_WEIGHTS ?? '')
      .split(',')
      .map((w) => Number(w.trim()));

    return urls.map((url, idx) => ({
      name: `backend-${idx + 1}`,
      url,
      weight: Number.isFinite(weights[idx]) && weights[idx] > 0 ? weights[idx] : 50,
      healthPath: process.env.BACKEND_HEALTH_PATH ?? '/health',
    }));
  }

  return [
    {
      name: 'backend-1',
      url: process.env.BACKEND_1_URL ?? 'http://127.0.0.1:4001',
      weight: Number(process.env.BACKEND_1_WEIGHT ?? 60),
      healthPath: process.env.BACKEND_1_HEALTH_PATH ?? '/health',
    },
    {
      name: 'backend-2',
      url: process.env.BACKEND_2_URL ?? 'http://127.0.0.1:4002',
      weight: Number(process.env.BACKEND_2_WEIGHT ?? 40),
      healthPath: process.env.BACKEND_2_HEALTH_PATH ?? '/health',
    },
  ];
}

const BACKENDS: BackendConfig[] = parseBackends();

const nodes: BackendNode[] = BACKENDS.map((config) => ({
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

const middleware = new TrafficMiddleware();

const HOP_BY_HOP_HEADERS = new Set([
  'connection',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
  'host',
]);

function updateLatency(node: BackendNode, latencyMs: number): void {
  const safe = Math.max(0, latencyMs);
  node.lastLatencyMs = safe;
  node.ewmaLatencyMs =
    node.ewmaLatencyMs === 0 ? safe : Math.round(EWMA_ALPHA * safe + (1 - EWMA_ALPHA) * node.ewmaLatencyMs);
}

function isCircuitOpen(node: BackendNode, now = Date.now()): boolean {
  if (node.circuitOpenUntil === 0) return false;
  if (now >= node.circuitOpenUntil) {
    node.circuitOpenUntil = 0;
    node.consecutiveFailures = 0;
    return false;
  }
  return true;
}

function getBackendStatus(node: BackendNode, now = Date.now()): BackendStatus {
  if (isCircuitOpen(node, now)) return 'circuit-open';
  if (!node.reachable) return 'down';
  if (!node.probeHealthy || node.consecutiveFailures >= FAILURE_THRESHOLD) return 'unhealthy';
  if (node.ewmaLatencyMs >= SLOW_LATENCY_MS) return 'slow';
  if (node.activeConns >= BUSY_CONNS_THRESHOLD) return 'busy';
  return 'ok';
}

function getLoadSnapshot(now = Date.now()): ServerLoadSnapshot {
  let totalActiveConns = 0;
  let maxEwmaLatencyMs = 0;
  let unhealthyBackends = 0;

  for (const n of nodes) {
    totalActiveConns += n.activeConns;
    if (n.ewmaLatencyMs > maxEwmaLatencyMs) maxEwmaLatencyMs = n.ewmaLatencyMs;
    const st = getBackendStatus(n, now);
    if (st === 'down' || st === 'unhealthy' || st === 'circuit-open') {
      unhealthyBackends += 1;
    }
  }

  return { totalActiveConns, maxEwmaLatencyMs, unhealthyBackends };
}

function recordSuccess(node: BackendNode, latencyMs: number): void {
  node.totalRequests += 1;
  updateLatency(node, latencyMs);
  node.consecutiveFailures = 0;
  node.circuitOpenUntil = 0;
  node.reachable = true;
  node.probeHealthy = true;
  node.lastError = null;
}

function recordFailure(node: BackendNode, latencyMs: number, reason: string, isDown = false): void {
  node.totalRequests += 1;
  node.failedRequests += 1;
  updateLatency(node, latencyMs);
  node.consecutiveFailures += 1;
  node.lastError = reason;
  if (isDown) node.reachable = false;
  node.probeHealthy = false;
  if (node.consecutiveFailures >= FAILURE_THRESHOLD) {
    node.circuitOpenUntil = Date.now() + COOLDOWN_MS;
  }
}

function rankBackends(allNodes: BackendNode[]): BackendNode[] {
  const now = Date.now();
  const scored = allNodes.map((node) => {
    const status = getBackendStatus(node, now);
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

async function probeBackend(node: BackendNode): Promise<void> {
  const probeUrl = new URL(node.config.healthPath, node.config.url).toString();
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), PROBE_TIMEOUT_MS);
  const started = Date.now();

  try {
    const res = await fetch(probeUrl, { method: 'GET', signal: controller.signal, cache: 'no-store' });
    clearTimeout(timer);
    const elapsed = Date.now() - started;
    node.lastCheckedAt = Date.now();
    updateLatency(node, elapsed);
    node.reachable = true;

    if (res.ok) {
      node.probeHealthy = true;
      node.lastError = null;
      if (node.consecutiveFailures > 0 && !isCircuitOpen(node)) {
        node.consecutiveFailures = Math.max(0, node.consecutiveFailures - 1);
      }
    } else {
      node.probeHealthy = false;
      node.consecutiveFailures += 1;
      node.lastError = `Health probe HTTP ${res.status}`;
      if (node.consecutiveFailures >= FAILURE_THRESHOLD) {
        node.circuitOpenUntil = Date.now() + COOLDOWN_MS;
      }
    }
  } catch (err) {
    clearTimeout(timer);
    const elapsed = Date.now() - started;
    node.lastCheckedAt = Date.now();
    updateLatency(node, elapsed);
    node.reachable = false;
    node.probeHealthy = false;
    node.consecutiveFailures += 1;
    node.lastError = `Probe error: ${(err as Error).message}`;
    if (node.consecutiveFailures >= FAILURE_THRESHOLD) {
      node.circuitOpenUntil = Date.now() + COOLDOWN_MS;
    }
  }
}

function startHealthMonitor(): NodeJS.Timeout {
  const tick = () => void Promise.all(nodes.map((n) => probeBackend(n)));
  tick();
  return setInterval(tick, HEALTH_INTERVAL_MS);
}

function buildForwardHeaders(req: IncomingMessage, extra: Record<string, string>): Headers {
  const headers = new Headers();
  for (const [key, value] of Object.entries(req.headers)) {
    if (!value) continue;
    if (HOP_BY_HOP_HEADERS.has(key.toLowerCase())) continue;
    if (Array.isArray(value)) {
      for (const v of value) headers.append(key, v);
    } else {
      headers.set(key, value);
    }
  }
  for (const [k, v] of Object.entries(extra)) {
    headers.set(k, v);
  }
  return headers;
}

function readRawBody(req: IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer | string) => {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function writeUpstreamHeaders(
  res: ServerResponse,
  upstreamHeaders: Headers,
  servedBy: string,
  mwHeaders: Record<string, string>
): void {
  upstreamHeaders.forEach((value, key) => {
    const lower = key.toLowerCase();
    if (HOP_BY_HOP_HEADERS.has(lower) || lower === 'content-length') return;
    res.setHeader(key, value);
  });
  for (const [k, v] of Object.entries(mwHeaders)) {
    res.setHeader(k, v);
  }
  res.setHeader('x-served-by', servedBy);
}

function sendJson(res: ServerResponse, status: number, payload: unknown, extraHeaders?: Record<string, string>): void {
  const body = JSON.stringify(payload, null, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body).toString(),
    'cache-control': 'no-store',
    ...(extraHeaders ?? {}),
  });
  res.end(body);
}

function getStats() {
  const now = Date.now();
  const load = getLoadSnapshot(now);
  return {
    backendCount: nodes.length,
    load,
    backends: nodes.map((n) => {
      const status = getBackendStatus(n, now);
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
        circuitOpenRemainingMs: isCircuitOpen(n, now) ? Math.max(0, n.circuitOpenUntil - now) : 0,
        lastCheckedAt: n.lastCheckedAt,
        lastError: n.lastError,
      };
    }),
    middleware: middleware.getSnapshot(load),
  };
}

async function handleProxy(req: IncomingMessage, res: ServerResponse): Promise<void> {
  const decision = middleware.evaluate(req, getLoadSnapshot());
  if (!decision.allowed) {
    sendJson(
      res,
      decision.status,
      {
        error: decision.message,
        rule: decision.ruleTriggered,
        underLoad: decision.underLoad,
        clientIp: decision.clientIp,
        userId: decision.userId,
        api: decision.apiKey,
        retryAfterSec: decision.retryAfterSec,
      },
      decision.headers
    );
    return;
  }

  const method = (req.method ?? 'GET').toUpperCase();
  const isSafeMethod = method === 'GET' || method === 'HEAD' || method === 'OPTIONS';
  const forwardHeaders = buildForwardHeaders(req, decision.headers);
  const rawBody = !isSafeMethod ? await readRawBody(req) : undefined;

  const candidates = rankBackends(nodes).slice(0, Math.min(MAX_ATTEMPTS, nodes.length));
  let lastReason = 'No upstream attempts succeeded';

  for (let i = 0; i < candidates.length; i += 1) {
    const node = candidates[i];
    const targetUrl = new URL(req.url ?? '/', node.config.url).toString();
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), UPSTREAM_TIMEOUT_MS);

    node.activeConns += 1;
    const started = Date.now();

    try {
      const upstreamRes = await fetch(targetUrl, {
        method,
        headers: forwardHeaders,
        body: !isSafeMethod && rawBody && rawBody.byteLength > 0 ? new Uint8Array(rawBody) : undefined,
        redirect: 'manual',
        signal: controller.signal,
      });

      clearTimeout(timer);
      const elapsed = Date.now() - started;
      node.activeConns = Math.max(0, node.activeConns - 1);

      if (upstreamRes.status >= 500) {
        recordFailure(node, elapsed, `HTTP ${upstreamRes.status}`, false);
        lastReason = `${node.config.name} responded with HTTP ${upstreamRes.status}`;
        if (!isSafeMethod) break;
        continue;
      }

      recordSuccess(node, elapsed);
      writeUpstreamHeaders(res, upstreamRes.headers, node.config.name, decision.headers);
      res.writeHead(upstreamRes.status);

      if (method === 'HEAD' || !upstreamRes.body) {
        res.end();
        return;
      }

      Readable.fromWeb(upstreamRes.body as unknown as import('node:stream/web').ReadableStream).pipe(res);
      return;
    } catch (err) {
      clearTimeout(timer);
      const elapsed = Date.now() - started;
      node.activeConns = Math.max(0, node.activeConns - 1);
      const msg = (err as Error).message;
      recordFailure(node, elapsed, msg, true);
      lastReason = `${node.config.name} error: ${msg}`;
      if (!isSafeMethod) break;
    }
  }

  sendJson(res, 503, { error: 'All backends unavailable', reason: lastReason }, decision.headers);
}

const monitorTimer = startHealthMonitor();

const server = http.createServer(async (req, res) => {
  const urlPath = (req.url ?? '/').split('?')[0];

  if (req.method === 'GET' && urlPath === '/health') {
    sendJson(res, 200, { status: 'ok', uptimeSec: Math.floor(process.uptime()), backends: nodes.length });
    return;
  }

  if (req.method === 'GET' && urlPath === '/stats') {
    sendJson(res, 200, getStats());
    return;
  }

  try {
    await handleProxy(req, res);
  } catch (err) {
    sendJson(res, 502, { error: 'Proxy internal error', detail: (err as Error).message });
  }
});

server.on('upgrade', (req: IncomingMessage, clientSocket, head: Buffer) => {
  const decision = middleware.evaluate(req, getLoadSnapshot());
  if (!decision.allowed) {
    const retry = decision.retryAfterSec ? `Retry-After: ${decision.retryAfterSec}\r\n` : '';
    clientSocket.write(
      `HTTP/1.1 ${decision.status} Blocked\r\nContent-Type: text/plain\r\n${retry}Connection: close\r\n\r\n${decision.message}`
    );
    clientSocket.destroy();
    return;
  }

  const chosen = rankBackends(nodes)[0];
  if (!chosen) {
    clientSocket.write('HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\nNo backend available');
    clientSocket.destroy();
    return;
  }

  const target = new URL(chosen.config.url);
  const isHttps = target.protocol === 'https:';
  const targetPort = target.port ? Number(target.port) : isHttps ? 443 : 80;
  chosen.activeConns += 1;

  const onConnected = (upstreamSocket: net.Socket | tls.TLSSocket) => {
    const reqPath = req.url ?? '/';
    const lines: string[] = [`GET ${reqPath} HTTP/1.1`];

    for (const [k, v] of Object.entries(req.headers)) {
      if (!v || k.toLowerCase() === 'host') continue;
      const val = Array.isArray(v) ? v.join(', ') : v;
      lines.push(`${k}: ${val}`);
    }
    lines.push(`Host: ${target.host}`);
    lines.push(`X-Forwarded-For: ${decision.clientIp}`);
    lines.push(`X-LB-User-Id: ${decision.userId}`);
    lines.push('\r\n');

    upstreamSocket.write(lines.join('\r\n'));
    if (head.length > 0) upstreamSocket.write(head);
    clientSocket.pipe(upstreamSocket);
    upstreamSocket.pipe(clientSocket);

    let cleaned = false;
    const cleanup = () => {
      if (cleaned) return;
      cleaned = true;
      chosen.activeConns = Math.max(0, chosen.activeConns - 1);
    };

    upstreamSocket.on('error', () => {
      cleanup();
      recordFailure(chosen, 0, 'WebSocket upstream error', true);
      clientSocket.destroy();
    });

    clientSocket.on('error', () => {
      cleanup();
      upstreamSocket.destroy();
    });

    upstreamSocket.on('close', cleanup);
    clientSocket.on('close', cleanup);
  };

  if (isHttps) {
    const tlsSocket = tls.connect(
      { host: target.hostname, port: targetPort, servername: target.hostname },
      () => onConnected(tlsSocket)
    );
    tlsSocket.on('error', () => {
      chosen.activeConns = Math.max(0, chosen.activeConns - 1);
      recordFailure(chosen, 0, 'WebSocket TLS error', true);
      clientSocket.destroy();
    });
  } else {
    const tcpSocket = net.connect(targetPort, target.hostname, () => onConnected(tcpSocket));
    tcpSocket.on('error', () => {
      chosen.activeConns = Math.max(0, chosen.activeConns - 1);
      recordFailure(chosen, 0, 'WebSocket TCP error', true);
      clientSocket.destroy();
    });
  }
});

server.on('close', () => {
  clearInterval(monitorTimer);
  middleware.destroy();
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Load balancer + WebSocket proxy listening on http://localhost:${PORT} (${nodes.length} backends)`);
});