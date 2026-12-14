# LoadCraft

**LoadCraft** (`openloadbalancer`) is a **free, open-source, serverless HTTP & WebSocket load balancer** built for small teams, indie developers, and growing applications that need resilient traffic routing without paying for managed load balancers.

Written in **TypeScript** with **zero runtime dependencies**, LoadCraft runs on **Cloudflare Workers** (`src/worker.ts`) and **Node.js** (`src/server.ts` + `src/middleware.ts`), supporting **two or more backends** (`BACKEND_URLS`, `BACKENDS_JSON`, or `BACKEND_1_*` / `BACKEND_2_*`).

---

## Architecture Overview

![Load Balancer Architecture Diagram](https://encrypted-tbn3.gstatic.com/licensed-image?q=tbn:ANd9GcSX_3A3aBhkjkN9H2NNJdxwVXnHTMHX2gEL6n4qAj-ra5pft814KuwntVMd7AcPlDIXIFWPNkkcsmAFwfE)

Incoming HTTP and WebSocket (`Upgrade: websocket`) traffic enters through the LoadCraft edge Worker or Node.js HTTP server:

1. **Ingress & Header Validation:** Extracts client IP (`CF-Connecting-IP`, `X-Forwarded-For`, `X-Real-IP`, or socket address), user identity (`X-User-Id`, `Authorization`, `session` cookie, or fallback IP), and API key (`METHOD:/pathname`), while enforcing header size and `Content-Length` checks.
2. **Load-Aware DDoS & Rate Middleware:** Evaluates live server load (`totalActiveConns`, `maxEwmaLatencyMs`, `unhealthyBackends`). Normal traffic gets generous limits so regular requests pass smoothly; heavy load tightens thresholds automatically across user bursts, global per-user quotas, repeated calls to the same API by the same user, same-IP multi-user pools, and per-API global limits, returning `429` with `Retry-After` and escalating block durations.
3. **10-Second Background Health Probes:** Periodically checks each backend's `healthPath` (`/health`) with a tight timeout and updates reachability, probe health, and EWMA latency.
4. **Multi-Factor Routing & Circuit Breaker:** Ranks candidate backends by health tier (`ok`, `busy`, `slow`, `unhealthy`, `down`, `circuit-open`), active connections divided by weight, EWMA latency, and consecutive failures, tripping circuits open after `FAILURE_THRESHOLD` failures for `COOLDOWN_MS`.
5. **Upstream Proxy & Retries:** Streams HTTP responses (with safe retries on `GET`, `HEAD`, and `OPTIONS`) or pipes bidirectional WebSocket sockets (`net.Socket` / `tls.TLSSocket` in Node.js, `fetch` upgrade in Workers), returning `503` when all backends are unavailable.

---

## Project Structure

```text
loadcraft/
├── src/
│   ├── middleware.ts      # Load-aware rate limiter, header validator & DDoS shield
│   ├── server.ts          # Node.js HTTP + WebSocket load balancer (multi-backend)
│   └── worker.ts          # Cloudflare Workers serverless edge load balancer
├── package.json
├── tsconfig.json
├── wrangler.jsonc         # Cloudflare Workers configuration
└── README.md

```

---

## Quick Start: Node.js (2 or More Backends)

1. **Install dependencies:**
```bash
pnpm install

```


2. **Run with comma-separated backend URLs and weights (PowerShell example):**
```powershell
$env:PORT = "3090"
$env:BACKEND_URLS = "[http://127.0.0.1:4001](http://127.0.0.1:4001),[http://127.0.0.1:4002](http://127.0.0.1:4002),[http://127.0.0.1:4003](http://127.0.0.1:4003)"
$env:BACKEND_WEIGHTS = "50,30,20"
$env:HEALTH_INTERVAL_MS = "10000"
pnpm run dev

```


Or pass custom names and health paths via `BACKENDS_JSON`:
```powershell
$env:BACKENDS_JSON = '[{"name":"node-a","url":"[http://127.0.0.1:4001](http://127.0.0.1:4001)","weight":50,"healthPath":"/health"},{"name":"node-b","url":"[http://127.0.0.1:4002](http://127.0.0.1:4002)","weight":30,"healthPath":"/health"},{"name":"node-c","url":"[http://127.0.0.1:4003](http://127.0.0.1:4003)","weight":20,"healthPath":"/health"}]'
pnpm run dev

```


3. **Check endpoints:**
* Health: `GET http://localhost:3090/health`
* Live metrics & middleware state: `GET http://localhost:3090/stats`



---

## Quick Start: Cloudflare Workers

1. **Configure `vars` in `wrangler.jsonc**` with your target backend URLs, weights, and rate-limit settings.
2. **Generate Worker types and type-check:**
```bash
pnpm exec wrangler types
pnpm run typecheck

```


3. **Run locally or deploy:**
```bash
pnpm run dev
pnpm run deploy

```



---

## Key Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `3000` | Node.js listening port |
| `BACKEND_URLS` | — | Comma-separated backend URLs (supports any count of backends) |
| `BACKEND_WEIGHTS` | `50` each | Comma-separated routing weights matching `BACKEND_URLS` |
| `BACKENDS_JSON` | — | JSON array of `{ name, url, weight, healthPath }` objects |
| `HEALTH_INTERVAL_MS` | `10000` | Background health check interval in milliseconds (10s) |
| `PROBE_TIMEOUT_MS` | `1500` | Health probe timeout in milliseconds |
| `UPSTREAM_TIMEOUT_MS` | `3500` | Upstream request timeout in milliseconds |
| `SLOW_LATENCY_MS` | `800` | EWMA latency threshold (ms) for marking a backend `slow` |
| `BUSY_CONNS_THRESHOLD` | `25` | Active connections threshold for marking a backend `busy` |
| `FAILURE_THRESHOLD` | `3` | Consecutive failures before tripping a circuit to `circuit-open` |
| `COOLDOWN_MS` | `15000` | Circuit breaker cooldown duration (ms) before half-open recovery |
| `LOAD_ACTIVE_CONNS` | `20` | Total active connections that activate tight load limits |
| `LOAD_LATENCY_MS` | `750` | Max backend latency (ms) that activates tight load limits |
| `BLOCK_DURATION_MS` | `300000` | Base block duration (5 minutes) for repeated abuse |

---

## License

MIT
