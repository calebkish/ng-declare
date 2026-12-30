import { createSignal, SIGNAL } from '@angular/core/primitives/signals';
import { describe, expect, it, vi } from 'vitest';
import {
  alwaysActiveProbe,
  defaultRefCountProbe,
  isLiveConsumerHooksSupported,
  liveConsumerHooksProbe,
} from './probe-strategy';

describe('RefCountProbe capability check', () => {
  it('detects that live-consumer hooks are supported on this Angular build', () => {
    expect(isLiveConsumerHooksSupported()).toBe(true);
  });

  it('defaults to the precise probe when supported', () => {
    expect(defaultRefCountProbe()).toBe(liveConsumerHooksProbe);
  });
});

describe('alwaysActiveProbe (fallback)', () => {
  it('reports watched immediately and never unwatched', () => {
    const [get] = createSignal(0);
    const onWatched = vi.fn();
    const onUnwatched = vi.fn();

    const dispose = alwaysActiveProbe.observe(get[SIGNAL], { onWatched, onUnwatched });

    expect(onWatched).toHaveBeenCalledTimes(1);
    expect(onUnwatched).not.toHaveBeenCalled();
    dispose();
    expect(onUnwatched).not.toHaveBeenCalled();
  });
});
