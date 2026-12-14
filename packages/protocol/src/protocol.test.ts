import assert from 'node:assert/strict';
import {describe, it} from 'node:test';
import {
  PROTOCOL_VERSION,
  FrameIdAllocator,
  isReady,
  parseFrame,
  peerSource,
  serializeFrame,
  fullJitterDelayMs,
  ProtocolError,
} from './index';

describe('protocol', () => {
  it('isReady requires all levels up', () => {
    assert.equal(
      isReady({transport: 'up', protocol: 'up', service: 'up'}),
      true,
    );
    assert.equal(
      isReady({transport: 'up', protocol: 'up', service: 'pending'}),
      false,
    );
  });

  it('roundtrips ping frame', () => {
    const raw = serializeFrame({
      v: PROTOCOL_VERSION,
      type: 'ping',
      intervalMs: 1000,
    });
    const frame = parseFrame(raw);
    assert.equal(frame.type, 'ping');
    if (frame.type === 'ping') {
      assert.equal(frame.intervalMs, 1000);
    }
  });

  it('roundtrips app frames with source + id', () => {
    const req = parseFrame(
      serializeFrame({
        v: PROTOCOL_VERSION,
        type: 'request',
        source: 'client',
        id: 3,
        method: 'echo',
        params: {a: 1},
      }),
    );
    assert.equal(req.type, 'request');
    if (req.type === 'request') {
      assert.equal(req.source, 'client');
      assert.equal(req.id, 3);
      assert.equal(req.method, 'echo');
    }

    const res = parseFrame(
      serializeFrame({
        v: PROTOCOL_VERSION,
        type: 'response',
        source: 'server',
        id: 3,
        ok: true,
        result: {a: 1},
      }),
    );
    assert.equal(res.type, 'response');
    if (res.type === 'response') {
      assert.equal(res.source, 'server');
      assert.equal(res.id, 3);
    }

    const ev = parseFrame(
      serializeFrame({
        v: PROTOCOL_VERSION,
        type: 'event',
        source: 'server',
        id: 9,
        name: 'tick',
        payload: {n: 1},
      }),
    );
    assert.equal(ev.type, 'event');
    if (ev.type === 'event') {
      assert.equal(ev.source, 'server');
      assert.equal(ev.id, 9);
      assert.equal(ev.name, 'tick');
    }
  });

  it('legacy app frames get source / event.id defaults', () => {
    const req = parseFrame(
      JSON.stringify({
        v: 1,
        type: 'request',
        id: 1,
        method: 'echo',
      }),
    );
    assert.equal(req.type, 'request');
    if (req.type === 'request') assert.equal(req.source, 'client');

    const res = parseFrame(
      JSON.stringify({v: 1, type: 'response', id: 1, ok: true, result: null}),
    );
    assert.equal(res.type, 'response');
    if (res.type === 'response') assert.equal(res.source, 'server');

    const ev = parseFrame(
      JSON.stringify({v: 1, type: 'event', name: 'x', payload: 1}),
    );
    assert.equal(ev.type, 'event');
    if (ev.type === 'event') {
      assert.equal(ev.source, 'server');
      assert.equal(ev.id, 0);
    }
  });

  it('rejects bad json / version / invalid source', () => {
    assert.throws(() => parseFrame('{'), ProtocolError);
    assert.throws(
      () => parseFrame(JSON.stringify({v: 99, type: 'ping'})),
      ProtocolError,
    );
    assert.throws(
      () =>
        parseFrame(
          JSON.stringify({
            v: 1,
            type: 'request',
            source: 'bot',
            id: 1,
            method: 'x',
          }),
        ),
      ProtocolError,
    );
  });

  it('peerSource and FrameIdAllocator', () => {
    assert.equal(peerSource('client'), 'server');
    assert.equal(peerSource('server'), 'client');
    const ids = new FrameIdAllocator();
    assert.equal(ids.alloc(), 1);
    assert.equal(ids.alloc(), 2);
  });

  it('fullJitterDelayMs stays within cap', () => {
    for (let i = 0; i < 20; i++) {
      const d = fullJitterDelayMs(10, 500, 3000);
      assert.ok(d >= 0 && d <= 3000);
    }
  });
});
