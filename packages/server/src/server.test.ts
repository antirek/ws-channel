import assert from 'node:assert/strict';
import {describe, it, before, after} from 'node:test';
import http from 'node:http';
import WebSocket from 'ws';
import {attach} from './index';
import {
  PROTOCOL_VERSION,
  parseFrame,
  serializeFrame,
} from '@mobilon/ws-channel-protocol';

function waitOpen(ws: WebSocket): Promise<void> {
  return new Promise((resolve, reject) => {
    ws.once('open', () => resolve());
    ws.once('error', reject);
  });
}

function nextFrame(ws: WebSocket, timeoutMs = 3000): Promise<ReturnType<typeof parseFrame>> {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('frame timeout')), timeoutMs);
    ws.once('message', (data) => {
      clearTimeout(t);
      try {
        resolve(parseFrame(String(data)));
      } catch (err) {
        reject(err);
      }
    });
  });
}

describe('ws-channel server', () => {
  let server: http.Server;
  let port: number;
  let attached: ReturnType<typeof attach>;

  before(async () => {
    server = http.createServer((_req, res) => {
      res.writeHead(200);
      res.end('ok');
    });
    attached = attach(server, {
      path: '/ws-channel',
      pingIntervalMs: 200,
      idleMissedPings: 5,
      authenticate: (token) =>
        token === 'bad' ?
          {ok: false, reason: 'bad token'} :
          {ok: true, subject: token || 'anon'},
      onRequest: async (method, params) => {
        if (method === 'echo') return params;
        if (method === 'boom') throw new Error('boom');
        return {method, params};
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

  it('hello → welcome → ping → service.ready', async () => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/ws-channel`);
    await waitOpen(ws);
    ws.send(
      serializeFrame({
        v: PROTOCOL_VERSION,
        type: 'hello',
        token: 't1',
      }),
    );
    let sawWelcome = false;
    let sawPing = false;
    let sawReady = false;
    for (let i = 0; i < 10 && !(sawWelcome && sawPing && sawReady); i++) {
      const f = await nextFrame(ws);
      if (f.type === 'welcome') sawWelcome = true;
      if (f.type === 'ping') {
        sawPing = true;
        ws.send(serializeFrame({v: PROTOCOL_VERSION, type: 'pong'}));
      }
      if (f.type === 'service.ready') sawReady = true;
    }
    assert.equal(sawWelcome, true);
    assert.equal(sawPing, true);
    assert.equal(sawReady, true);
    ws.close();
  });

  it('request echo and error', async () => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/ws-channel`);
    await waitOpen(ws);
    ws.send(
      serializeFrame({v: PROTOCOL_VERSION, type: 'hello', token: 't2'}),
    );
    await nextFrame(ws); // welcome
    await nextFrame(ws); // ping
    ws.send(
      serializeFrame({
        v: PROTOCOL_VERSION,
        type: 'request',
        id: 1,
        method: 'echo',
        params: {a: 1},
      }),
    );
    let response;
    for (let i = 0; i < 6; i++) {
      const f = await nextFrame(ws);
      if (f.type === 'response' && f.id === 1) {
        response = f;
        break;
      }
    }
    assert.ok(response);
    assert.equal(response!.type, 'response');
    if (response!.type === 'response') {
      assert.equal(response.ok, true);
      assert.deepEqual(response.result, {a: 1});
    }

    ws.send(
      serializeFrame({
        v: PROTOCOL_VERSION,
        type: 'request',
        id: 2,
        method: 'boom',
      }),
    );
    let errResp;
    for (let i = 0; i < 6; i++) {
      const f = await nextFrame(ws);
      if (f.type === 'response' && f.id === 2) {
        errResp = f;
        break;
      }
    }
    assert.ok(errResp);
    if (errResp!.type === 'response') {
      assert.equal(errResp.ok, false);
      assert.equal(errResp.error?.message, 'boom');
    }
    ws.close();
  });

  it('rejects bad auth', async () => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/ws-channel`);
    await waitOpen(ws);
    const closed = new Promise<number>((resolve) => {
      ws.once('close', (code) => resolve(code));
    });
    ws.send(
      serializeFrame({v: PROTOCOL_VERSION, type: 'hello', token: 'bad'}),
    );
    const code = await closed;
    assert.equal(code, 4401);
  });

  it('tracks connection metrics', async () => {
    const acceptsBefore = attached.metrics.accepts;
    const ws = new WebSocket(`ws://127.0.0.1:${port}/ws-channel`);
    await waitOpen(ws);
    await new Promise((r) => setTimeout(r, 20));
    assert.ok(attached.getConnectionCount() >= 1);
    assert.ok(attached.metrics.accepts >= acceptsBefore + 1);
    ws.close();
    await new Promise((r) => setTimeout(r, 50));
  });

  it('stores client.metrics reports per session', async () => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/ws-channel`);
    await waitOpen(ws);
    ws.send(serializeFrame({v: PROTOCOL_VERSION, type: 'hello', token: 'ok'}));
    await nextFrame(ws); // welcome
    await nextFrame(ws); // ping
    ws.send(serializeFrame({v: PROTOCOL_VERSION, type: 'pong'}));
    await new Promise((r) => setTimeout(r, 30));
    const before = attached.metrics.client_reports;
    ws.send(
      serializeFrame({
        v: PROTOCOL_VERSION,
        type: 'request',
        id: 7,
        method: 'client.metrics',
        params: {v: 1, trigger: 'ready', ttfrMs: 42, tabs: 3, sharedMode: 'worker'},
      }),
    );
    const res = await nextFrame(ws);
    assert.equal(res.type, 'response');
    assert.equal((res as {ok: boolean}).ok, true);
    assert.ok(attached.metrics.client_reports >= before + 1);
    const clients = attached.getClientMetrics();
    assert.ok(clients.some((c) => c.tabs === 3 && c.ttfrMs === 42));
    ws.close();
    await new Promise((r) => setTimeout(r, 50));
    assert.equal(attached.getClientMetrics().length, 0);
  });
});
