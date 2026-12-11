import assert from 'node:assert/strict';
import {describe, it} from 'node:test';
import {LevelController} from './levels';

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
    assert.equal(c.ready, false);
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

  it('notifies listeners', () => {
    const c = new LevelController();
    let n = 0;
    c.onChange(() => {
      n++;
    });
    c.setOne('transport', 'up');
    assert.ok(n >= 1);
  });
});
