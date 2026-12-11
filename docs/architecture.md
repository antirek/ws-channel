# ws-channel architecture (canonical)

Redmine [#17297](http://redmine.mobilon.ru/issues/17297). Full plan lives in architecture-docs.

## READY levels

```
ready ⇔ transport=up ∧ protocol=up ∧ service=up
```

| Level | Meaning |
|-------|---------|
| transport | WS OPEN + current generation |
| protocol | app-level ping within watchdog (~2× interval) |
| service | handshake / `service.ready` |

Cascade: transport↓ → protocol↓ service↓; protocol↓ → service↓; service↓ does **not** close the socket.

## Packages

- `@mobilon/ws-channel-protocol` — frames `v=1`, errors, jitter helper
- `@mobilon/ws-channel-client` — `WsChannel`, SharedWorker entry
- `@mobilon/ws-channel-server` — `attach(httpServer, options)`

## Protocol (JSON text)

`hello` → `welcome` → server `ping` / client `pong` → `service.ready`  
`request` / `response` · `event` · `service.not_ready`

## Client transport

| Mode | When |
|------|------|
| `shared` | browser default; SharedWorker owns one WS |
| `direct` | Node / tests / opt-out |

Core owner logic: `SharedSocketOwner` / `SharedOwnerRegistry` (`shared-owner.ts`).  
`response` → only requesting tab; `event` → fan-out. Covered by `shared-owner.test.ts` (mock ports + real server).

Fallback without SharedWorker: Web Locks leader (MVP may fall through to direct if lock not acquired).

## Server

`attach({ path: '/ws-channel', pingIntervalMs, authenticate, onRequest, maxConnections, acceptRatePerSec })`

Metrics: `connections_current`, `accepts`, `closes`, `zombie_closes`, `rejects`.

## Demo

```bash
npm install && npm test && npm run demo
# http://127.0.0.1:4077/
```

Scenarios: freeze, service down/up, flap, multi-tab (shared → 1 connection).

Browser smoke: `e2e/` (Playwright) — 2 pages → +1 `/metrics` connection, `sharedMode=worker`.
