import {
  DestroyRef,
  inject,
  Injector,
  type Signal,
  type ValueEqualityFn,
} from '@angular/core';
import { createSignal, SIGNAL } from '@angular/core/primitives/signals';
import { tap, type Observable, type Unsubscribable } from 'rxjs';
import { defaultRefCountProbe, type RefCountProbe } from './probe-strategy';

/**
 * Schedules `fn` to run after `delayMs`; returns a function that cancels it.
 * Abstracted so the grace window can be driven deterministically in tests.
 */
export type GraceScheduler = (fn: () => void, delayMs: number) => () => void;

const defaultGraceScheduler: GraceScheduler = (fn, delayMs) => {
  const id = setTimeout(fn, delayMs);
  return () => clearTimeout(id);
};

/**
 * Runs `fn` after the current synchronous work, off the reactive-graph stack.
 * Abstracted so activation timing is controllable in tests.
 */
export type ActivationScheduler = (fn: () => void) => void;

const defaultActivationScheduler: ActivationScheduler = (fn) => queueMicrotask(fn);

export interface ToSignalRefCountedOptions<T> {
  /** Value the signal holds before the source has emitted / while dormant. */
  initialValue?: T;
  /** Equality used by the underlying signal. Defaults to Angular's `Object.is`-based check. */
  equal?: ValueEqualityFn<T>;
  /**
   * Optional injector whose `DestroyRef` also tears down the subscription (and
   * cancels any pending grace timer) when that context is destroyed.
   *
   * This is not required: teardown is normally driven by ref-counting (the last
   * watcher leaving), so the signal can be created outside any injection context
   * — e.g. in a plain store factory. If omitted, an ambient `DestroyRef` is used
   * when one is available, otherwise cleanup is purely watcher-driven.
   *
   * One exception: when the private-internals probe is unavailable and the
   * always-active fallback is used, a `DestroyRef` is mandatory (the fallback
   * never unwatches), so an injector or injection context must be provided.
   */
  injector?: Injector;
  /**
   * How long (ms) to stay subscribed after the last watcher goes away before
   * unsubscribing from the source.
   *
   * When omitted (the default), the source is unsubscribed on a **microtask**
   * right after the last unwatch (not a timer) — `toSignalRefCounted` acts as a
   * transparent ref-counter and leaves any grace period to the source itself
   * (e.g. `share`'s `resetOnRefCountZero: () => timer(ms)`). The microtask (vs a
   * synchronous call) keeps the source's teardown off Angular's reactive-graph
   * stack, so teardown code may safely touch signals. Provide a number to have
   * this signal hold the subscription open that many ms after the last watcher
   * instead, which is handy when the source has no grace mechanism of its own.
   */
  keepAlive?: number;
  /** Rethrow source errors (asynchronously) instead of swallowing them. */
  rejectErrors?: boolean;
  /**
   * Strategy used to detect watch/unwatch transitions. Defaults to the precise
   * private-internals probe, falling back to eager subscription if unsupported.
   */
  probe?: RefCountProbe;
  /** Test seam: overrides the grace-window timer. */
  graceScheduler?: GraceScheduler;
  /** Test seam: overrides how activation is deferred off the graph stack. */
  activationScheduler?: ActivationScheduler;
}

/**
 * Like `toSignal`, but subscribes to `source` only while the resulting signal
 * has at least one live watcher (a template binding, an `effect`, or a watched
 * `computed`), and unsubscribes once the last watcher goes away (after an
 * optional grace window).
 *
 * This lets a source built with `share({ resetOnRefCountZero: ... })` actually
 * reset when nothing is observing it — something the stock `toSignal` prevents,
 * because it stays subscribed until the creating context is destroyed (forever,
 * for a `providedIn: 'root'` service).
 *
 * Watcher detection is push-based via {@link installLiveConsumerHooks}; there is
 * no polling. Passive one-off reads never activate the subscription.
 *
 * Without an `initialValue`, the signal holds `undefined` until the source first
 * emits, so the result is typed `Signal<T | undefined>`.
 */
export function toSignalRefCounted<T>(source: Observable<T>): Signal<T | undefined>;
export function toSignalRefCounted<T>(
  source: Observable<T>,
  options: ToSignalRefCountedOptions<T | undefined> & { initialValue?: undefined },
): Signal<T | undefined>;
export function toSignalRefCounted<T>(
  source: Observable<T>,
  options: ToSignalRefCountedOptions<T | null> & { initialValue: null },
): Signal<T | null>;
export function toSignalRefCounted<T, const U extends T>(
  source: Observable<T>,
  options: ToSignalRefCountedOptions<T | U> & { initialValue: U },
): Signal<T | U>;
export function toSignalRefCounted<T>(
  source: Observable<T>,
  options: ToSignalRefCountedOptions<T | undefined> = {},
): Signal<T | undefined> {
  const destroyRef = resolveDestroyRef(options.injector);

  const scheduleGrace = options.graceScheduler ?? defaultGraceScheduler;
  const scheduleActivation = options.activationScheduler ?? defaultActivationScheduler;
  // Omitted keepAlive => tear down synchronously on the last unwatch and let the
  // source own any grace period. A provided value keeps the subscription open
  // that many ms via the grace scheduler.
  const keepAlive = options.keepAlive;
  const immediateTeardown = keepAlive === undefined;

  const equal = options.equal as ValueEqualityFn<T | undefined> | undefined;
  const [get, set] = createSignal<T | undefined>(options.initialValue, equal);
  const node = get[SIGNAL];

  // --- ref-count state machine ---
  let destroyed = false;
  let watched = false; // reflects the live-consumer boundary from the hooks
  let subscribed = false;
  let activationPending = false;
  let teardownPending = false;
  let subscription: Unsubscribable | undefined;
  let cancelGrace: (() => void) | undefined;

  function markTerminated(): void {
    // The source ended (error/complete). Release our state so a later re-watch
    // can start a fresh subscription. The signal keeps its last value.
    subscribed = false;
    subscription = undefined;
  }

  function subscribe(): void {
    if (destroyed || subscribed) return;
    subscribed = true;
    // Safe to notify here: we run off the reactive-graph stack (see scheduler).
    subscription = source.pipe(
      tap({
        unsubscribe: () => {
          set(options.initialValue);
        },
      }),
    ).subscribe({
      next: (value) => set(value),
      error: (err) => {
        markTerminated();
        if (options.rejectErrors ?? true) {
          // Surface asynchronously so we don't throw inside RxJS delivery.
          scheduleActivation(() => {
            throw err;
          });
        }
      },
      complete: () => markTerminated(),
    });
  }

  function unsubscribe(): void {
    subscribed = false;
    subscription?.unsubscribe();
    subscription = undefined;
  }

  const probe = options.probe ?? defaultRefCountProbe();
  if (!destroyRef && probe.kind === 'always-active') {
    // The fallback never fires `onUnwatched`, so `DestroyRef` is its only path to
    // teardown. Without one it would subscribe forever.
    throw new Error(
      '`toSignalRefCounted` requires an injector or injection context here: the ' +
        'private signal internals are unavailable, so it falls back to eager ' +
        'subscription that can only be torn down via DestroyRef. Pass ' +
        '`options.injector` or call it in an injection context.',
    );
  }
  const disposeProbe = probe.observe(node, {
    onWatched: () => {
      if (destroyed) return;
      watched = true;
      // A watcher reappeared before the grace timer fired: cancel teardown.
      cancelGrace?.();
      cancelGrace = undefined;
      if (subscribed || activationPending) return;
      activationPending = true;
      scheduleActivation(() => {
        activationPending = false;
        if (watched && !destroyed) subscribe();
      });
    },
    onUnwatched: () => {
      if (destroyed) return;
      watched = false;
      // If activation is still pending, its deferred callback will see
      // `watched === false` and skip subscribing.
      if (!subscribed) return;
      if (immediateTeardown) {
        // Defer off the reactive-graph stack: the source's teardown runs
        // arbitrary user code (e.g. `resetOnRefCountZero`, `finalize`) that may
        // write to signals, which is illegal inside the graph mutation we're in.
        // A microtask keeps it effectively immediate and bridges a same-tick
        // unwatch->rewatch (the callback re-checks `watched`).
        if (teardownPending) return;
        teardownPending = true;
        scheduleActivation(() => {
          teardownPending = false;
          if (!watched && !destroyed) unsubscribe();
        });
        return;
      }
      if (cancelGrace) return;
      cancelGrace = scheduleGrace(() => {
        cancelGrace = undefined;
        if (!watched) unsubscribe();
      }, keepAlive ?? 0);
    },
  });

  destroyRef?.onDestroy(() => {
    destroyed = true;
    cancelGrace?.();
    cancelGrace = undefined;
    unsubscribe();
    disposeProbe();
  });

  return get;
}

/**
 * Resolves a `DestroyRef` for optional context-scoped teardown: from an explicit
 * injector, else the ambient injection context if there is one, else `null`
 * (pure ref-counting). Never throws when called outside an injection context.
 */
function resolveDestroyRef(injector?: Injector): DestroyRef | null {
  if (injector) return injector.get(DestroyRef);
  try {
    return inject(DestroyRef, { optional: true });
  } catch {
    return null; // not in an injection context
  }
}
