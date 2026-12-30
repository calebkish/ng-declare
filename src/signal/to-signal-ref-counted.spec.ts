import {
  ApplicationRef,
  ChangeDetectionStrategy,
  Component,
  effect,
  EffectRef,
  Injector,
  signal,
  type Signal,
} from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { catchError, merge, NEVER, Observable, of, share, Subject, tap } from 'rxjs';
import { beforeEach, describe, expect, it } from 'vitest';
import { alwaysActiveProbe } from './probe-strategy';
import { toSignalRefCounted } from './to-signal-ref-counted';

// Fails to compile when A and B are not the same type
type Equals<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false;
function expectType<T extends true>(): void {}

/**
 * Deterministic control over the two async seams so tests never depend on real
 * timers or microtask ordering.
 */
function makeSchedulers() {
  const activations: Array<() => void> = [];
  const graces: Array<() => void> = [];
  return {
    activationScheduler: (fn: () => void) => activations.push(fn),
    graceScheduler: (fn: () => void) => {
      graces.push(fn);
      return () => {
        const i = graces.indexOf(fn);
        if (i >= 0) graces.splice(i, 1);
      };
    },
    flushActivation: () => {
      while (activations.length) activations.shift()!();
    },
    flushGrace: () => {
      graces.splice(0).forEach((fn) => fn());
    },
  };
}

/** A cold observable that counts subscribe/unsubscribe and lets the test emit. */
function instrumentedSource() {
  const state = {
    subscribes: 0,
    unsubscribes: 0,
    emit: (_v: number) => {},
  };
  const source = new Observable<number>((subscriber) => {
    state.subscribes++;
    state.emit = (v) => subscriber.next(v);
    return () => {
      state.unsubscribes++;
      state.emit = () => {};
    };
  });
  return { source, state };
}

describe('toSignalRefCounted', () => {
  let appRef: ApplicationRef;
  let injector: Injector;

  beforeEach(() => {
    appRef = TestBed.inject(ApplicationRef);
    injector = TestBed.inject(Injector);
  });

  function watchWithEffect(sig: Signal<number>, onValue?: (v: number) => void): EffectRef {
    const ref = TestBed.runInInjectionContext(() =>
      effect(() => {
        const v = sig();
        onValue?.(v);
      }),
    );
    appRef.tick(); // run the effect so it becomes a live consumer
    return ref;
  }

  it('widens the return type based on initialValue', () => {
    TestBed.runInInjectionContext(() => {
      const noInitialValue = toSignalRefCounted(of(1));
      const keepAlive = toSignalRefCounted(of(1), { keepAlive: 1 });
      const nullInitialValue = toSignalRefCounted(of(1), { initialValue: null });
      const numberInitialValue = toSignalRefCounted(of(1), { initialValue: 0 });

      expectType<Equals<typeof noInitialValue, Signal<number | undefined>>>();
      expectType<Equals<typeof keepAlive, Signal<number | undefined>>>();
      expectType<Equals<typeof nullInitialValue, Signal<number | null>>>();
      expectType<Equals<typeof numberInitialValue, Signal<number>>>();
      expect(numberInitialValue()).toBe(0);
    });
  });

  it('types equal for source values as well as initialValue', () => {
    TestBed.runInInjectionContext(() => {
      const source = of({ id: 1 });
      const noInitialValue = toSignalRefCounted(source, { equal: (a, b) => a?.id === b?.id });
      const nullInitialValue = toSignalRefCounted(source, { initialValue: null, equal: (a, b) => a?.id === b?.id });
      toSignalRefCounted(source, { initialValue: { id: 0 }, equal: (a, b) => a.id === b.id });

      expectType<Equals<typeof noInitialValue, Signal<{ id: number } | undefined>>>();
      expectType<Equals<typeof nullInitialValue, Signal<{ id: number } | null>>>();
      expect(noInitialValue()).toBeUndefined();
    });
  });

  it('does not subscribe until it has a live watcher', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();

    TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    s.flushActivation();
    expect(state.subscribes).toBe(0);
  });

  it('subscribes when watched and pushes emitted values into the signal', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();
    let seen = -1;

    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    watchWithEffect(sig, (v) => (seen = v));
    expect(state.subscribes).toBe(0); // activation is deferred off the graph stack
    s.flushActivation();
    expect(state.subscribes).toBe(1);

    state.emit(42);
    appRef.tick();
    expect(seen).toBe(42);
  });

  it('unsubscribes on a microtask (no grace timer) when keepAlive is omitted', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();

    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    const ref = watchWithEffect(sig);
    s.flushActivation();
    expect(state.subscribes).toBe(1);

    ref.destroy();
    expect(state.unsubscribes).toBe(0); // deferred off the graph stack...
    s.flushActivation();
    expect(state.unsubscribes).toBe(1); // ...and runs on the microtask
  });

  it('holds the subscription for the grace window when keepAlive is provided', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();

    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        keepAlive: 2000,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    const ref = watchWithEffect(sig);
    s.flushActivation();
    expect(state.subscribes).toBe(1);

    ref.destroy();
    expect(state.unsubscribes).toBe(0); // still within grace window
    s.flushGrace();
    expect(state.unsubscribes).toBe(1);
  });

  it('resets the signal to initialValue when the source is unsubscribed (keepAlive omitted)', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();

    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    const ref = watchWithEffect(sig);
    s.flushActivation();
    state.emit(42);
    appRef.tick();
    expect(sig()).toBe(42);

    ref.destroy();
    expect(sig()).toBe(42); // teardown is deferred, so the value is retained until then
    s.flushActivation(); // deferred teardown -> unsubscribe -> reset
    expect(state.unsubscribes).toBe(1);
    expect(sig()).toBe(0); // back to initialValue
  });

  it('resets the signal to initialValue only after the grace window when keepAlive is provided', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();

    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        keepAlive: 2000,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    const ref = watchWithEffect(sig);
    s.flushActivation();
    state.emit(42);
    appRef.tick();
    expect(sig()).toBe(42);

    ref.destroy();
    expect(sig()).toBe(42); // still within the grace window: value (and subscription) retained
    s.flushGrace(); // grace window elapses -> unsubscribe -> reset
    expect(state.unsubscribes).toBe(1);
    expect(sig()).toBe(0); // back to initialValue
  });

  it('re-subscribes with a fresh subscription after re-watching', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();

    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    const ref1 = watchWithEffect(sig);
    s.flushActivation();
    ref1.destroy();
    s.flushActivation(); // run the deferred teardown
    expect(state.unsubscribes).toBe(1);

    watchWithEffect(sig);
    s.flushActivation();
    expect(state.subscribes).toBe(2);
  });

  it('keeps the subscription if a watcher reappears within the grace window', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();

    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        keepAlive: 2000,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    const ref1 = watchWithEffect(sig);
    s.flushActivation();

    ref1.destroy(); // schedules teardown
    watchWithEffect(sig); // re-watch cancels it before it fires
    s.flushGrace();
    s.flushActivation();

    expect(state.subscribes).toBe(1);
    expect(state.unsubscribes).toBe(0);
  });

  it('works with no injection context or injector (pure ref-counting)', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();

    // Created directly in the test body — not an injection context.
    const sig = toSignalRefCounted(source, {
      initialValue: 0,
      activationScheduler: s.activationScheduler,
      graceScheduler: s.graceScheduler,
    });

    const ref = watchWithEffect(sig);
    s.flushActivation();
    expect(state.subscribes).toBe(1);

    ref.destroy();
    s.flushActivation();
    expect(state.unsubscribes).toBe(1); // teardown driven purely by unwatch
  });

  it('throws without an injector when forced onto the always-active fallback', () => {
    const { source } = instrumentedSource();

    // No injection context, no injector, and a probe that can't self-tear-down.
    expect(() =>
      toSignalRefCounted(source, { initialValue: 0, probe: alwaysActiveProbe }),
    ).toThrowError(/injector or injection context/i);
  });

  it('does not subscribe for a passive one-off read', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();

    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    TestBed.runInInjectionContext(() => sig()); // read with no reactive context
    s.flushActivation();

    expect(state.subscribes).toBe(0);
  });

  it('subscribes eagerly (no ref-counting) with the always-active fallback probe', () => {
    const { source, state } = instrumentedSource();
    const s = makeSchedulers();

    TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        probe: alwaysActiveProbe,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    s.flushActivation();
    expect(state.subscribes).toBe(1); // subscribed with no watcher at all
  });

  it('lets a share({ resetOnRefCountZero }) source reset between watch cycles', () => {
    let factoryRuns = 0;
    const shared = new Observable<number>((subscriber) => {
      const runId = ++factoryRuns;
      subscriber.next(runId);
      return () => {};
    }).pipe(share({ resetOnRefCountZero: true }));

    const s = makeSchedulers();
    let seen = -1;

    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(shared, {
        initialValue: 0,
        injector,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    const ref1 = watchWithEffect(sig, (v) => (seen = v));
    s.flushActivation();
    appRef.tick();
    expect(seen).toBe(1);

    ref1.destroy();
    s.flushActivation(); // deferred teardown -> unsubscribe -> refcount 0 -> shared resets

    watchWithEffect(sig, (v) => (seen = v));
    s.flushActivation();
    appRef.tick();
    expect(factoryRuns).toBe(2); // source re-created, not replayed
    expect(seen).toBe(2);
  });

  // Diagnosis for "the source disconnects when it errors": a `catchError` that
  // maps the error to a value COMPLETES the stream, and `share`'s default
  // `resetOnComplete: true` then tears down the connection even while watched.
  // This is RxJS composition, not toSignalRefCounted.
  it('a catchError-completing source lets share disconnect on complete while still watched', () => {
    const events: string[] = [];
    const upstream = new Subject<number>();
    const source = upstream.pipe(
      catchError(() => of(-1)), // error -> value -> COMPLETE
      share({ resetOnRefCountZero: false }), // resetOnComplete defaults to true
      tap({ finalize: () => events.push('finalize') }),
    );

    const s = makeSchedulers();
    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    watchWithEffect(sig);
    s.flushActivation();
    upstream.error(new Error('boom')); // -> catchError -> of(-1) -> complete
    appRef.tick();

    expect(sig()).toBe(-1); // the caught-error value still reaches the signal
    expect(events).toContain('finalize'); // ...but share disconnected on completion
  });

  // The fix: keep the stream from ever completing by merging with NEVER *after*
  // the catchError, so `resetOnComplete` never fires and the source stays
  // connected while watched.
  it('merging with NEVER after catchError keeps the connection alive while watched', () => {
    const events: string[] = [];
    const upstream = new Subject<number>();
    const source = merge(upstream.pipe(catchError(() => of(-1))), NEVER).pipe(
      share({ resetOnRefCountZero: false }),
      tap({ finalize: () => events.push('finalize') }),
    );

    const s = makeSchedulers();
    const sig = TestBed.runInInjectionContext(() =>
      toSignalRefCounted(source, {
        initialValue: 0,
        activationScheduler: s.activationScheduler,
        graceScheduler: s.graceScheduler,
      }),
    );

    watchWithEffect(sig);
    s.flushActivation();
    upstream.error(new Error('boom'));
    appRef.tick();

    expect(sig()).toBe(-1);
    expect(events).not.toContain('finalize'); // NEVER absorbs the completion; stays connected
  });

  it('runs source teardown off the graph stack when a template @if unwatches during CD', async () => {
    // Reproduces the demo: resetOnRefCountZero writes to a signal. If teardown
    // ran synchronously inside the @if's view destruction, that write would be
    // an illegal signal write mid-graph-mutation. Deferring it makes it safe.
    const resetRuns = signal(0);
    const shared = new Observable<number>((subscriber) => {
      subscriber.next(1);
      return () => {};
    }).pipe(
      share({
        resetOnRefCountZero: () => {
          resetRuns.update((n) => n + 1); // signal write inside source teardown
          return NEVER;
        },
      }),
    );

    @Component({
      template: '@if (show()) {<span>{{ sig() }}</span>}',
      changeDetection: ChangeDetectionStrategy.OnPush,
    })
    class Host {
      readonly show = signal(true);
      readonly sig = toSignalRefCounted(shared, { initialValue: 0 });
    }

    const fixture = TestBed.createComponent(Host);
    fixture.detectChanges();
    await fixture.whenStable(); // activation microtask -> subscribe

    fixture.componentInstance.show.set(false);
    fixture.detectChanges(); // @if destroys the span -> unwatch during CD
    await fixture.whenStable(); // deferred teardown -> resetOnRefCountZero

    expect(resetRuns()).toBe(1);
  });
});
