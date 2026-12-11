import assert from 'node:assert/strict';
import {describe, it} from 'node:test';
import {
  PROTOCOL_VERSION,
  isReady,
  parseFrame,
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

  it('rejects bad json / version', () => {
    assert.throws(() => parseFrame('{'), ProtocolError);
    assert.throws(
      () => parseFrame(JSON.stringify({v: 99, type: 'ping'})),
      ProtocolError,
    );
  });

  it('fullJitterDelayMs stays within cap', () => {
    for (let i = 0; i < 20; i++) {
      const d = fullJitterDelayMs(10, 500, 3000);
      assert.ok(d >= 0 && d <= 3000);
    }
  });
});
