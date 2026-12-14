# ws-channel

Парный npm client/server: duplex WebSocket с **честным READY**, request/event, безопасным reconnect и **одним** shared-соединением на много вкладок.

> Не Socket.IO / Centrifugo drop-in — тонкий in-house стек под контракт Mobilon (#17297).

- Redmine: [#17297](http://redmine.mobilon.ru/issues/17297)
- Архитектура: [`docs/architecture.md`](./docs/architecture.md)
- План (space): `architecture-docs/plans/ws-channel-architecture-and-plan.md`
- Repo: https://github.com/antirek/ws-channel · packages `@mobilon/ws-channel-*`

---

## Фишки реализации

### Честный READY (3 уровня)

Приложение смотрит только на `isReady` / события `ready` | `not_ready`. Под капотом:

| Уровень | Смысл |
|---------|--------|
| **transport** | WebSocket `OPEN` + identity текущего сокета (generation) |
| **protocol** | app-level JSON `ping` укладывается в watchdog (~2× interval) |
| **service** | handshake / кадр `service.ready` |

```
ready ⇔ transport ∧ protocol ∧ service = up
```

Каскад:

- `transport↓` → protocol↓ и service↓  
- `protocol↓` → service↓ (сокет может жить до `forceReconnect`)  
- `service↓` → **сокет не рвём**; handshake можно повторить на том же соединении  

`OPEN` ≠ живой канал: NAT / freeze LB / фон вкладки ловятся protocol-watchdog, а не native RFC ping (в browser JS его нет).

### Протокол `v=1` (JSON text)

Кадры: `hello` → `welcome` → server `ping` / client `pong` → `service.ready`  
плюс `request` / `response`, `event`, `service.not_ready`.

- Path по умолчанию: `/ws-channel`
- Auth: `hello.token` + server hook `authenticate`
- `request.id` — **монотонный** на жизнь клиента (не сбрасывается на reconnect)
- Принимаем ответы/события только от **current** socket (stale `onclose` игнорируется)

### Request lifecycle без «висяков»

- `request` при `!ready` → сразу `NotReadyError` (без скрытой очереди)
- timeout → `TimeoutError`
- close / `forceReconnect` / `stop` → reject всех pending (`ConnectionClosedError`)
- Публичные ошибки: `NotReadyError`, `TimeoutError`, `ConnectionClosedError`, `ProtocolError`

### Reconnect с full jitter

- Backoff + **full jitter** + ceiling (`reconnectBaseMs` / `reconnectCapMs`)
- `forceReconnect`: сразу обнулить current → close stale → schedule (не ждать `onclose`)
- После стабильного `ready` backoff сбрасывается (`stableReadyMs`)
- Ping watchdog: нет ping → protocol↓ → forceReconnect

### Multi-tab: N вкладок → 1 WebSocket

Browser default: `transport: 'shared'`.

```
Tab A ──port──┐
Tab B ──port──┼── SharedSocketOwner (SharedWorker) ── WS ──► server
Tab C ──port──┘
```

| Поведение | Деталь |
|-----------|--------|
| Один owner на `channelKey` | SharedWorker держит WS, HB, registry |
| `response` | только во вкладку-источник (`id → port`) |
| `event` | fan-out всем attached tabs |
| Закрытие вкладки | не рвёт WS, пока есть ports |
| Последняя вкладка | graceful close / idle |
| Kill worker / socket | один reconnect, не лавина N сокетов |
| Fallback | Web Locks leader (без SharedWorker); иначе `direct` |
| Node / tests | `transport: 'direct'` |

Контракт вкладки единый: `start` / `request` / `on(...)` — приложение не пишет SharedWorker вручную.

`channelKey` = f(origin, url, subject): для amoCRM-виджета — origin **бандла**, не host amoCRM.

### Server `attach()`

- Подключается к существующему `http.Server` (`noServer` upgrade)
- Server-driven heartbeat + idle close (zombie)
- Soft limits: `maxConnections`, `acceptRatePerSec`
- `onRequest(method, params, ctx)` → response; `ctx.sendEvent` / `setServiceReady` / `setFrozen` / `close`
- Метрики: `connections_current`, `accepts`, `closes`, `zombie_closes`, `rejects`, `client_reports`
- Опционально браузер → сервер: `clientMetrics: true | { ttfr, tabs }` → `request('client.metrics')`; snapshots через `getClientMetrics()` (subject/session, `ttfrMs`, `tabs`, `sharedMode`)

Single-node MVP (Redis / sticky / resume — вне скоупа).

### Demo + тесты

Интерактивное демо (`npm run demo` → http://127.0.0.1:4077/):

| Сценарий | Ожидание |
|----------|----------|
| Freeze | protocol↓ / not_ready ≤ ~2×interval → reconnect → ready |
| Service down/up | service↓ без разрыва transport; up без F5 |
| Flap / forceReconnect | 1 current socket; сервер не копит stale |
| Multi-tab | несколько вкладок → 1 WS (`/metrics`) |
| Echo / broadcast | request + event fan-out |

Автотесты:

- Unit: levels cascade, protocol, client direct, server hello/auth/echo
- Multi-tab owner (Node): 5 ports → 1 WS, fan-out, response routing, last-tab, kill→1 reconnect
- Playwright (`e2e/`): 2 Chromium pages → `sharedMode=worker`, один session, `/metrics` +1

---

## Packages

| Package | Role |
|---------|------|
| `@mobilon/ws-channel-protocol` | types, parse/serialize, `source`+`id` app frames, errors, jitter |
| `@mobilon/ws-channel-client` | `WsChannel` (+ `onRequest`), SharedWorker / `SharedSocketOwner` |
| `@mobilon/ws-channel-server` | `attach` + `ctx.sendEvent` / `ctx.request` (S→C invoke) |

Publish target: внутренний npm registry, scope `@mobilon/*`.

```bash
npm run publish:registry   # protocol → client → server → http://npm.services.mobilon.ru/
```

Первый consumer spike: **umbo** (`VITE_WS_TRANSPORT=ws-channel`) — см. wiki `syntheses/ws-channel-umbo-spike.md`.

---

## Quick start

```bash
npm install
npm test          # unit + multi-tab owner
npm run demo      # http://127.0.0.1:4077/
npm run test:e2e  # Playwright (нужен: cd e2e && npm i && npx playwright install chromium)
```

### Client

```ts
import { WsChannel } from '@mobilon/ws-channel-client';

const ch = new WsChannel({
  url: 'ws://127.0.0.1:4077/ws-channel',
  getToken: async () => 'demo-token',
  transport: 'direct', // browser default: 'shared' + sharedWorkerUrl
  channelKey: 'demo:app',
});

ch.on('ready', () => console.log('ready', ch.getLevels()));
ch.on('not_ready', () => console.log('not ready', ch.getLevels()));
ch.on('event', (e) => console.log(e.id, e.source, e.name, e.payload));
ch.on('levels', (levels, ready) => { /* UI */ });

await ch.start();
const res = await ch.request('echo', { hello: 'world' });
```

App frames: `{ v, type, source:'client'|'server', id, … }` (D12). Legacy frames without `source`/`event.id` still parse.

### Server

```ts
import http from 'node:http';
import { attach } from '@mobilon/ws-channel-server';

const server = http.createServer();
attach(server, {
  path: '/ws-channel',
  pingIntervalMs: 1000,
  authenticate: (token) =>
    token ? { ok: true, subject: token } : { ok: false, reason: 'no token' },
  onRequest: async (method, params, ctx) => {
    if (method === 'echo') return params;
    ctx.sendEvent('tick', { at: Date.now() });
    // optional: const local = await ctx.request('getState');
    return { ok: true };
  },
});
server.listen(4077);
```

Client `onRequest` handles server→client invoke.

---

## Proxy / ops (кратко)

- `Upgrade` / `Connection` для WS; idle timeout proxy **≫** `pingInterval`
- `wss` termination на edge; path `/ws-channel` не конфликтует с `/socket.io`
- CSP: `worker-src` для SharedWorker bundle

---

## Out of scope (MVP)

- protobuf / SSE primary / long-poll  
- Redis pub/sub, sticky multi-node, message resume  
- Drop-in совместимость с Socket.IO  
- Очередь `request` при `!ready` (пока только `NotReadyError`)  
