import assert from 'node:assert/strict';
import {describe, it, before, after, beforeEach, afterEach} from 'node:test';
import http from 'node:http';
import WebSocket from 'ws';
import {attach, type ConnectionContext} from '@mobilon/ws-channel-server';
import {
  SharedOwnerRegistry,
  SharedSocketOwner,
  TabPort,
} from './shared-owner';

/** In-memory MessagePort twin for Node tests. */
class MockPort implements TabPort {
  peer: MockPort | null = null;
  inbox: unknown[] = [];
  onmessage: ((ev: {data: unknown}) => void) | null = null;

  postMessage(message: unknown): void {
    const peer = this.peer;
    if (!peer) return;
    queueMicrotask(() => {
      peer.inbox.push(message);
      peer.onmessage?.({data: message});
    });
  }
}

function twinPorts(): {ownerEnd: MockPort; tabEnd: MockPort} {
  const ownerEnd = new MockPort();
  const tabEnd = new MockPort();
  ownerEnd.peer = tabEnd;
  tabEnd.peer = ownerEnd;
  return {ownerEnd, tabEnd};
}

function waitFor(
  pred: () => boolean,
  timeoutMs = 4000,
  label = 'condition',
): Promise<void> {
  return new Promise((resolve, reject) => {
    const start = Date.now();
    const tick = () => {
      if (pred()) return resolve();
      if (Date.now() - start > timeoutMs) {
        return reject(new Error(`timeout waiting for ${label}`));
      }
      setTimeout(tick, 15);
    };
    tick();
  });
}

function waitReady(owner: SharedSocketOwner): Promise<void> {
  return waitFor(
    () => {
      const l = owner.getLevels();
      return l.transport === 'up' && l.protocol === 'up' && l.service === 'up';
    },
    5000,
    'owner ready',
  );
}

describe('SharedSocketOwner multi-tab', () => {
  let server: http.Server;
  let port: number;
  let attached: ReturnType<typeof attach>;
  let registry: SharedOwnerRegistry;
  const contexts = new Map<string, ConnectionContext>();

  before(async () => {
    server = http.createServer((_req, res) => {
      res.writeHead(200);
      res.end('ok');
    });
    attached = attach(server, {
      path: '/ws-channel',
      pingIntervalMs: 100,
      idleMissedPings: 20,
      onConnection: (ctx) => {
        contexts.set(ctx.sessionId, ctx);
      },
      onRequest: async (method, params, ctx) => {
        contexts.set(ctx.sessionId, ctx);
        if (method === 'echo') return {echo: params, sessionId: ctx.sessionId};
        if (method === 'broadcast') {
          ctx.sendEvent('fanout', params);
          return {ok: true};
        }
        return {method};
      },
    });
    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', () => resolve());
    });
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no port');
    port = addr.port;
  });

  after(async () => {
    attached.close();
    await new Promise<void>((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });
  });

  beforeEach(() => {
    registry = new SharedOwnerRegistry(WebSocket as any, {
      reconnectDelayMs: 40,
    });
  });

  afterEach(() => {
    registry.destroyAll();
  });

  function url(): string {
    return `ws://127.0.0.1:${port}/ws-channel`;
  }

  function attachTab(
    key: string,
    tabIndex: number,
  ): {owner: SharedSocketOwner; ownerEnd: MockPort; tabEnd: MockPort} {
    const {ownerEnd, tabEnd} = twinPorts();
    // Owner receives messages from tabEnd via wiring: tab posts to ownerEnd
    // In real SharedWorker, port is bidirectional. Here:
    // - tabEnd.postMessage → ownerEnd.onmessage (owner side receives)
    // - ownerEnd.postMessage → tabEnd.onmessage (tab receives)
    ownerEnd.onmessage = (ev) => {
      registry.dispatch(key, ownerEnd, ev.data as Record<string, unknown>);
    };
    const owner = registry.dispatch(key, ownerEnd, {
      type: 'init',
      url: url(),
      channelKey: key,
      token: `tab-${tabIndex}`,
    });
    return {owner, ownerEnd, tabEnd};
  }

  it('N tabs share one server WebSocket', async () => {
    const key = 'mt-one-ws';
    const tabs = [0, 1, 2, 3, 4].map((i) => attachTab(key, i));
    await waitReady(tabs[0].owner);

    assert.equal(tabs[0].owner.getPortCount(), 5);
    assert.equal(attached.getConnectionCount(), 1);
    // All tabs same session
    const session = tabs[0].owner.getSessionId();
    assert.ok(session);
    for (const t of tabs) {
      assert.equal(t.owner.getSessionId(), session);
      assert.equal(t.owner, tabs[0].owner);
    }
  });

  it('event fan-out to all attached tabs', async () => {
    const key = 'mt-fanout';
    const tabs = [0, 1, 2].map((i) => attachTab(key, i));
    await waitReady(tabs[0].owner);

    const events: unknown[][] = tabs.map(() => []);
    tabs.forEach((t, i) => {
      t.tabEnd.onmessage = (ev) => {
        const msg = ev.data as {type?: string};
        if (msg?.type === 'event') events[i].push(ev.data);
      };
    });

    // request from tab0 triggers server event on same connection
    tabs[0].tabEnd.postMessage({
      type: 'request',
      id: 101,
      method: 'broadcast',
      params: {hello: 'all'},
    });

    await waitFor(
      () => events.every((list) => list.length >= 1),
      3000,
      'fan-out',
    );
    for (const list of events) {
      const ev = list[0] as {name: string; payload: unknown};
      assert.equal(ev.name, 'fanout');
      assert.deepEqual(ev.payload, {hello: 'all'});
    }
  });

  it('response routes only to requesting tab', async () => {
    const key = 'mt-route';
    const tabs = [0, 1, 2].map((i) => attachTab(key, i));
    await waitReady(tabs[0].owner);

    const responses: unknown[][] = [[], [], []];
    tabs.forEach((t, i) => {
      t.tabEnd.onmessage = (ev) => {
        const msg = ev.data as {type?: string};
        if (msg?.type === 'response') responses[i].push(ev.data);
      };
    });

    // Clear microtask noise from init, then request from tab #1 only
    await new Promise((r) => setTimeout(r, 30));
    responses.forEach((r) => (r.length = 0));

    tabs[1].tabEnd.postMessage({
      type: 'request',
      id: 7,
      method: 'echo',
      params: {from: 'tab1'},
    });

    await waitFor(() => responses[1].length >= 1, 3000, 'response to tab1');

    assert.equal(responses[1].length, 1);
    assert.equal(responses[0].length, 0);
    assert.equal(responses[2].length, 0);
    const resp = responses[1][0] as {id: number; ok: boolean; result: any};
    assert.equal(resp.id, 7);
    assert.equal(resp.ok, true);
    assert.equal(resp.result.echo.from, 'tab1');
  });

  it('closing 4/5 tabs keeps the connection; last tab closes it', async () => {
    const key = 'mt-last';
    const tabs = [0, 1, 2, 3, 4].map((i) => attachTab(key, i));
    await waitReady(tabs[0].owner);
    assert.equal(attached.getConnectionCount(), 1);

    for (let i = 0; i < 4; i++) {
      tabs[i].tabEnd.postMessage({type: 'detach'});
      await new Promise((r) => setTimeout(r, 20));
    }
    assert.equal(tabs[4].owner.getPortCount(), 1);
    assert.equal(attached.getConnectionCount(), 1);
    assert.ok(registry.get(key));

    tabs[4].tabEnd.postMessage({type: 'detach'});
    await waitFor(
      () => attached.getConnectionCount() === 0 && registry.size() === 0,
      3000,
      'last tab close',
    );
  });

  it('kill socket reconnects once (not N sockets)', async () => {
    const key = 'mt-kill';
    const tabs = [0, 1, 2].map((i) => attachTab(key, i));
    await waitReady(tabs[0].owner);
    const firstSession = tabs[0].owner.getSessionId();
    assert.ok(firstSession);
    assert.equal(attached.getConnectionCount(), 1);

    const acceptsBefore = attached.metrics.accepts;
    tabs[0].owner.killSocket('test-kill');

    await waitReady(tabs[0].owner);
    const secondSession = tabs[0].owner.getSessionId();
    assert.ok(secondSession);
    assert.notEqual(secondSession, firstSession);
    assert.equal(attached.getConnectionCount(), 1);
    // one new accept (not one per tab)
    assert.ok(attached.metrics.accepts <= acceptsBefore + 2);
    assert.equal(tabs[0].owner.getPortCount(), 3);
  });

  it('server invoke fan-out: first tab result wins', async () => {
    const key = 'mt-invoke';
    const tabs = [0, 1].map((i) => attachTab(key, i));
    await waitReady(tabs[0].owner);
    const sessionId = tabs[0].owner.getSessionId();
    assert.ok(sessionId);
    const ctx = contexts.get(sessionId!);
    assert.ok(ctx);

    let answered = 0;
    tabs.forEach((t) => {
      t.tabEnd.onmessage = (ev) => {
        const msg = ev.data as {
          type?: string;
          id?: number;
          method?: string;
          params?: unknown;
        };
        if (msg?.type !== 'invoke') return;
        answered++;
        // only tab0 replies — first (only) result wins
        if (t === tabs[0]) {
          t.tabEnd.postMessage({
            type: 'invoke-result',
            id: msg.id,
            ok: true,
            result: {from: 'tab0', params: msg.params},
          });
        }
      };
    });

    const result = await ctx!.request('getTabState', {n: 1}, 3000);
    assert.deepEqual(result, {from: 'tab0', params: {n: 1}});
    assert.equal(answered, 2); // both tabs saw invoke
  });
});
