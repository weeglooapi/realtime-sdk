import { afterEach, describe, expect, it, vi } from 'vitest';

import { Emitter } from '../../src/emitter';

class Events extends Emitter<{ tick: (n: number) => void }> {
  fire(n: number): void {
    this.emit('tick', n);
  }
}

describe('Emitter', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('calls listeners in order, once listeners once, and stops a listener on request', () => {
    const events = new Events();
    const seen: string[] = [];
    const stop = events.on('tick', (n) => seen.push(`a${n}`));
    events.once('tick', (n) => seen.push(`b${n}`));

    events.fire(1);
    stop();
    events.fire(2);

    expect(seen).toEqual(['a1', 'b1']);
  });

  it('stops a once listener by the listener it was added with', () => {
    const events = new Events();
    const listener = vi.fn();
    events.once('tick', listener);

    events.off('tick', listener);
    events.fire(1);

    expect(listener).not.toHaveBeenCalled();
  });

  it('keeps calling the other listeners when one throws, and reports the error outside the emit', () => {
    vi.useFakeTimers();
    const events = new Events();
    const seen: number[] = [];
    events.on('tick', () => {
      throw new Error('listener failed');
    });
    events.on('tick', (n) => seen.push(n));

    expect(() => events.fire(1)).not.toThrow();
    expect(seen).toEqual([1]);
    expect(() => vi.runAllTimers()).toThrow('listener failed');
  });
});
