import assert from 'node:assert/strict';
import {describe, it, before, after} from 'node:test';
import http from 'node:http';
import {attach, ConnectionContext} from '@mobilon/ws-channel-server';
import {WsChannel} from './channel';
import {NotReadyError, TimeoutError} from './errors';
import {LevelController} from './levels';

function waitReady(ch: WsChannel, timeoutMs = 5000): Promise<void> {
  if (ch.isReady) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('ready timeout')), timeoutMs);
    const off = ch.on('ready', () => {
      clearTimeout(t);
      off();
      resolve();
    });
  });
}

describe('LevelController', () => {
  it('cascades transport down', () => {
    const c = new LevelController();
    c.set({transport: 'up', protocol: 'up', service: 'up'});
    assert.equal(c.ready, true);
    c.setOne('transport', 'down');
    assert.deepEqual(c.getSnapshot(), {
      transport: 'down',
      protocol: 'down',
      service: 'down',
    });
  });

  it('cascades protocol down to service only', () => {
    const c = new LevelController();
    c.set({transport: 'up', protocol: 'up', service: 'up'});
    c.setOne('protocol', 'down');
    const s = c.getSnapshot();
    assert.equal(s.transport, 'up');
    assert.equal(s.protocol, 'down');
    assert.equal(s.service, 'down');
  });
});

describe('WsChannel direct', () => {
  let server: http.Server;
  let port: number;
  let attached: ReturnType<typeof attach>;
  const contexts = new Map<string, ConnectionContext>();

  before(async () => {
    server = http.createServer((_req, res) => {
      res.writeHead(200);
      res.end('ok');
    });
    attached = attach(server, {
      path: '/ws-channel',
      pingIntervalMs: 150,
      idleMissedPings: 8,
      onRequest: async (method, params, ctx) => {
        contexts.set(ctx.sessionId, ctx);
        if (method === 'echo') return params;
        if (method === 'slow') {
          await new Promise((r) => setTimeout(r, 200));
          return {ok: true};
        }
        if (method === 'serviceDown') {
          ctx.setServiceReady(false, 'test');
          return {ok: true};
        }
        if (method === 'serviceUp') {
          ctx.setServiceReady(true);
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

  it('reaches ready and echoes', async () => {
    const ch = new WsChannel({
      url: `ws://127.0.0.1:${port}/ws-channel`,
      transport: 'direct',
      getToken: async () => 'client-test',
      requestTimeoutMs: 3000,
    });
    await ch.start();
    await waitReady(ch);
    assert.equal(ch.isReady, true);
    const levels = ch.getLevels();
    assert.equal(levels.transport, 'up');
    assert.equal(levels.protocol, 'up');
    assert.equal(levels.service, 'up');
    const res = await ch.request('echo', {x: 42});
    assert.deepEqual(res, {x: 42});
    ch.stop();
  });

  it('request while not ready throws NotReadyError', async () => {
    const ch = new WsChannel({
      url: `ws://127.0.0.1:${port}/ws-channel`,
      transport: 'direct',
    });
    await assert.rejects(() => ch.request('echo'), NotReadyError);
  });

  it('request times out', async () => {
    const ch = new WsChannel({
      url: `ws://127.0.0.1:${port}/ws-channel`,
      transport: 'direct',
      requestTimeoutMs: 50,
    });
    await ch.start();
    await waitReady(ch);
    await assert.rejects(() => ch.request('slow'), TimeoutError);
    ch.stop();
  });

  it('service down without tearing transport', async () => {
    const ch = new WsChannel({
      url: `ws://127.0.0.1:${port}/ws-channel`,
      transport: 'direct',
    });
    await ch.start();
    await waitReady(ch);
    const sessionId = ch.getSessionId();
    assert.ok(sessionId);
    await ch.request('serviceDown');
    await new Promise((r) => setTimeout(r, 80));
    assert.equal(ch.isReady, false);
    assert.equal(ch.getLevels().transport, 'up');
    // ensureService may flip service to pending while retrying handshake
    assert.notEqual(ch.getLevels().service, 'up');
    const ctx = contexts.get(sessionId!);
    assert.ok(ctx);
    ctx!.setServiceReady(true);
    await waitReady(ch, 3000);
    assert.equal(ch.isReady, true);
    ch.stop();
  });

  it('rejects pending on stop', async () => {
    const ch = new WsChannel({
      url: `ws://127.0.0.1:${port}/ws-channel`,
      transport: 'direct',
      requestTimeoutMs: 5000,
    });
    await ch.start();
    await waitReady(ch);
    const p = ch.request('slow');
    ch.stop();
    await assert.rejects(p);
  });

  it('reconnects after forceReconnect', async () => {
    const ch = new WsChannel({
      url: `ws://127.0.0.1:${port}/ws-channel`,
      transport: 'direct',
      reconnectBaseMs: 50,
      reconnectCapMs: 200,
    });
    await ch.start();
    await waitReady(ch);
    const firstSession = ch.getSessionId();
    ch.forceReconnect('test');
    assert.equal(ch.isReady, false);
    await waitReady(ch, 5000);
    assert.ok(ch.getSessionId());
    // new session after reconnect
    assert.notEqual(ch.getSessionId(), firstSession);
    ch.stop();
  });

  it('handles server→client invoke via onRequest', async () => {
    const ch = new WsChannel({
      url: `ws://127.0.0.1:${port}/ws-channel`,
      transport: 'direct',
      getToken: async () => 'duplex',
      onRequest: async (method, params) => {
        if (method === 'getLocal') return {local: true, params};
        throw new Error(`unknown ${method}`);
      },
    });
    await ch.start();
    await waitReady(ch);
    const sessionId = ch.getSessionId();
    assert.ok(sessionId);
    // populate contexts map (set on first client→server request)
    await ch.request('echo', {warm: 1});
    const ctx = contexts.get(sessionId!);
    assert.ok(ctx);
    const result = await ctx!.request('getLocal', {k: 2}, 3000);
    assert.deepEqual(result, {local: true, params: {k: 2}});
    ch.stop();
  });
});
