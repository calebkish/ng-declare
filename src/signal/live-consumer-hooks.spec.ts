import { createSignal, createWatch, SIGNAL, type Watch } from '@angular/core/primitives/signals';
import { describe, expect, it, vi } from 'vitest';
import { installLiveConsumerHooks } from './live-consumer-hooks';

/**
 * A watch is an always-live consumer, so running one that reads `read` makes
 * that producer live — the same graph transition a template binding or `effect`
 * triggers, but without any Angular DI or change detection.
 */
function liveConsumer(read: () => void): Watch {
  const watch = createWatch(
    () => read(),
    (w) => w.run(),
    false,
  );
  watch.run();
  return watch;
}

describe('installLiveConsumerHooks', () => {
  it('does not fire on install or on passive reads', () => {
    const [get] = createSignal(0);
    const onWatched = vi.fn();
    const onUnwatched = vi.fn();

    installLiveConsumerHooks(get[SIGNAL], { onWatched, onUnwatched });
    get(); // passive read, no reactive context

    expect(onWatched).not.toHaveBeenCalled();
    expect(onUnwatched).not.toHaveBeenCalled();
  });

  it('fires onWatched on the first live consumer and onUnwatched on the last', () => {
    const [get] = createSignal(0);
    const onWatched = vi.fn();
    const onUnwatched = vi.fn();
    installLiveConsumerHooks(get[SIGNAL], { onWatched, onUnwatched });

    const a = liveConsumer(() => get());
    expect(onWatched).toHaveBeenCalledTimes(1);
    expect(onUnwatched).not.toHaveBeenCalled();

    const b = liveConsumer(() => get());
    expect(onWatched).toHaveBeenCalledTimes(1); // second consumer must not re-fire

    a.destroy();
    expect(onUnwatched).not.toHaveBeenCalled(); // one watcher remains

    b.destroy();
    expect(onUnwatched).toHaveBeenCalledTimes(1);
  });

  it('re-fires onWatched after going fully unwatched then watched again', () => {
    const [get] = createSignal(0);
    const onWatched = vi.fn();
    const onUnwatched = vi.fn();
    installLiveConsumerHooks(get[SIGNAL], { onWatched, onUnwatched });

    liveConsumer(() => get()).destroy();
    expect(onWatched).toHaveBeenCalledTimes(1);
    expect(onUnwatched).toHaveBeenCalledTimes(1);

    liveConsumer(() => get());
    expect(onWatched).toHaveBeenCalledTimes(2);
  });

  it('stops firing after uninstall', () => {
    const [get] = createSignal(0);
    const onWatched = vi.fn();
    const onUnwatched = vi.fn();
    const uninstall = installLiveConsumerHooks(get[SIGNAL], { onWatched, onUnwatched });

    uninstall();
    const c = liveConsumer(() => get());
    c.destroy();

    expect(onWatched).not.toHaveBeenCalled();
    expect(onUnwatched).not.toHaveBeenCalled();
  });
});
