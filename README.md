# ws-channel

Парный npm client/server: duplex WebSocket с честным READY (transport → protocol → service), request/event, reconnect и SharedWorker multi-tab.

- Redmine: [#17297](http://redmine.mobilon.ru/issues/17297)
- План: `architecture-docs/plans/ws-channel-architecture-and-plan.md`

## Packages

| Package | Role |
|---------|------|
| `@mobilon/ws-channel-protocol` | types, frame parse/serialize, errors |
| `@mobilon/ws-channel-client` | browser + Node (`direct` / `shared`) |
| `@mobilon/ws-channel-server` | Node `attach()` on HTTP server |

## Quick start

```bash
npm install
npm test
npm run demo
# open http://127.0.0.1:4077/
```

## Client (sketch)

```ts
import { WsChannel } from '@mobilon/ws-channel-client';

const ch = new WsChannel({
  url: 'ws://127.0.0.1:4077/ws-channel',
  getToken: async () => 'demo-token',
  transport: 'direct', // browser default: 'shared'
});

ch.on('ready', () => console.log('ready'));
ch.on('event', (e) => console.log(e.name, e.payload));
await ch.start();
const res = await ch.request('echo', { hello: 'world' });
```

## Demo scenarios

- **Freeze** — stop server pings → protocol down → reconnect
- **Service down** — service.not_ready without tearing transport
- **Flap** — rapid reconnect without socket pile-up
- **Multi-tab** — open several tabs → server shows 1 connection (shared mode)
