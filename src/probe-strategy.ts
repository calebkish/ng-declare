import { VERSION } from '@angular/core';
import { createSignal, createWatch, SIGNAL, type ReactiveNode } from '@angular/core/primitives/signals';
import {
  installLiveConsumerHooks,
  type LiveConsumerHooks,
  type UninstallHooks,
} from './live-consumer-hooks';

/**
 * Pluggable strategy for detecting when a reactive node gains its first live
 * watcher and loses its last one. This is the seam that lets the ref-counted
 * signal swap detection mechanisms without touching the state machine that
 * consumes it.
 *
 * - `'live-consumer-hooks'`: exact, push-based, via private framework internals.
 * - `'always-active'`: safe fallback that behaves like the stock `toSignal`
 *   (subscribe eagerly, tear down only on destroy) when the internals don't
 *   match the shape we rely on.
 *
 * A future public-API "ping/poll" strategy can drop in here as a third option.
 */
export interface RefCountProbe {
  readonly kind: 'live-consumer-hooks' | 'always-active';
  /** Wire watch/unwatch detection for `node`; returns a disposer. */
  observe(node: ReactiveNode, hooks: LiveConsumerHooks): UninstallHooks;
}

/** Precise push-based detection via {@link installLiveConsumerHooks}. */
export const liveConsumerHooksProbe: RefCountProbe = {
  kind: 'live-consumer-hooks',
  observe: (node, hooks) => installLiveConsumerHooks(node, hooks),
};

/**
 * Fallback: report "watched" immediately and never "unwatched" (until dispose),
 * yielding stock `toSignal` semantics — always subscribed for the lifetime of
 * the creating context. Used when the private internals can't be relied upon.
 */
export const alwaysActiveProbe: RefCountProbe = {
  kind: 'always-active',
  observe: (_node, hooks) => {
    hooks.onWatched();
    // eslint-disable-next-line @typescript-eslint/no-empty-function
    return () => {};
  },
};

let cachedSupport: boolean | undefined;

/**
 * Runtime capability check (memoized). Rather than sniff version strings, this
 * exercises the mechanism end-to-end: install the hook on a throwaway signal,
 * make it live via a `createWatch` consumer, and confirm both callbacks fire on
 * the real graph transitions. If Angular ever changes the internals, this
 * returns `false` and we degrade instead of misbehaving.
 */
export function isLiveConsumerHooksSupported(): boolean {
  if (cachedSupport !== undefined) return cachedSupport;
  cachedSupport = runCapabilityCheck();
  return cachedSupport;
}

function runCapabilityCheck(): boolean {
  try {
    const [get] = createSignal(0);
    const node = get[SIGNAL];
    // The field we redefine must exist and start empty.
    if (!node || !('consumers' in node) || node.consumers !== undefined) {
      return false;
    }

    let watched = false;
    let unwatched = false;
    const uninstall = installLiveConsumerHooks(node, {
      onWatched: () => (watched = true),
      onUnwatched: () => (unwatched = true),
    });

    const watch = createWatch(
      () => get(),
      (w) => w.run(),
      false,
    );
    watch.run(); // -> first live consumer -> onWatched
    watch.destroy(); // -> last live consumer gone -> onUnwatched
    uninstall();

    return watched && unwatched;
  } catch {
    return false;
  }
}

/** Resets the memoized capability check. Intended for tests. */
export function resetLiveConsumerHooksSupport(): void {
  cachedSupport = undefined;
}

/**
 * The probe used when the caller doesn't supply one: the precise strategy if the
 * internals check out, otherwise the safe always-active fallback (with a warning).
 */
export function defaultRefCountProbe(): RefCountProbe {
  if (isLiveConsumerHooksSupported()) {
    return liveConsumerHooksProbe;
  }
  console.warn(
    `[toSignalRefCounted] Angular ${VERSION.full} signal internals don't match ` +
      `the expected shape; falling back to eager subscription with no ref-counted ` +
      `teardown. Pass an explicit \`probe\` to override.`,
  );
  return alwaysActiveProbe;
}
