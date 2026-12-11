# ws-channel Playwright e2e

Browser smoke against the demo (`apps/demo-*`). Unit/multi-tab owner logic stays in `packages/*/src/*.test.ts`.

## Scenario coverage

| Demo / AC scenario | Where covered | Playwright? |
|--------------------|---------------|-------------|
| Freeze → not_ready → reconnect | demo UI manual; direct client unit | deferred |
| Service down/up without tear | `client.test.ts` + demo | deferred |
| Flap / forceReconnect | `client.test.ts` + demo | deferred |
| **N tabs → 1 WS (SharedWorker)** | `shared-owner.test.ts` (Node) | **yes — smoke** |
| Event fan-out / response routing | `shared-owner.test.ts` | deferred (browser) |
| Close 4/5 → last closes | `shared-owner.test.ts` | deferred |
| Kill worker → one session | `shared-owner.test.ts` | deferred |

Playwright here only validates what Node mocks cannot: **real Chromium SharedWorker + two pages + `/metrics`**.

## Run

```bash
# from repo root (builds demo first)
npm run test:e2e

# or
cd e2e && npm install && npx playwright install chromium && npm test
```

Uses `webServer` → demo on `http://127.0.0.1:4077` (`reuseExistingServer` locally).
