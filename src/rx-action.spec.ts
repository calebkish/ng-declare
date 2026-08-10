import { DestroyRef, Injector, runInInjectionContext } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { MatSnackBar } from '@angular/material/snack-bar';
import { EMPTY, Observable, of, Subject, throwError } from 'rxjs';
import type { Mock } from 'vitest';
import { rxAction } from './rx-action';
import { registerSnackbar } from './snackbar-ref';

describe('rxAction', () => {
  let injector: Injector;
  let snackBarOpen: Mock;

  beforeEach(() => {
    snackBarOpen = vi.fn();

    const mockSnackbar = { open: snackBarOpen } as unknown as MatSnackBar;
    registerSnackbar(mockSnackbar);

    TestBed.configureTestingModule({
      providers: [{ provide: MatSnackBar, useValue: mockSnackbar }],
    });

    injector = TestBed.inject(Injector);
  });

  function createAction<TResponse, TPayload = void>(
    f$: (payload: TPayload) => Observable<TResponse>,
    failMessage: Parameters<typeof rxAction>[1] = 'Error',
  ) {
    return runInInjectionContext(injector, () =>
      rxAction<TResponse, TPayload>(f$, failMessage),
    );
  }

  describe('initial state', () => {
    it('should start with loading: false, no data, no error', () => {
      const m = createAction(() => of('result'));
      expect(m.signal()).toEqual({ loading: false, data: undefined, error: undefined });
    });
  });

  describe('successful trigger', () => {
    it('should transition to loading then success', () => {
      const subject = new Subject<string>();
      const m = createAction<string, void>(() => subject.asObservable());

      m.trigger();
      expect(m.signal().loading).toBe(true);
      expect(m.signal().data).toBeUndefined();

      subject.next('hello');
      subject.complete();
      expect(m.signal().loading).toBe(false);
      expect(m.signal().data).toBe('hello');
      expect(m.signal().error).toBeUndefined();
    });
  });

  describe('error handling', () => {
    it('should transition to loading then error', () => {
      const error = new Error('fail');
      const m = createAction<string, void>(() => throwError(() => error));

      m.trigger();
      expect(m.signal().loading).toBe(false);
      expect(m.signal().error).toBe(error);
      expect(m.signal().data).toBeUndefined();
      expect(snackBarOpen).toHaveBeenCalled();
    });
  });

  describe('switchMap cancellation (second trigger cancels first)', () => {
    it('should cancel previous request on new trigger', () => {
      const subject1 = new Subject<string>();
      const subject2 = new Subject<string>();
      let callCount = 0;
      const m = createAction<string, number>(() => {
        callCount++;
        return callCount === 1 ? subject1.asObservable() : subject2.asObservable();
      });

      m.trigger(1);
      expect(m.signal().loading).toBe(true);

      m.trigger(2);
      expect(m.signal().loading).toBe(true);

      // Complete first subject - should be ignored since cancelled
      subject1.next('first');
      subject1.complete();
      expect(m.signal().data).toBeUndefined();
      expect(m.signal().loading).toBe(true);

      subject2.next('second');
      subject2.complete();
      expect(m.signal().data).toBe('second');
      expect(m.signal().loading).toBe(false);
    });
  });

  describe('data signal', () => {
    it('should reflect current data', () => {
      const m = createAction<string>(() => of('result'));

      expect(m.data()).toBeUndefined();
      m.trigger();
      expect(m.data()).toBe('result');
    });
  });

  describe('observable ($) emissions', () => {
    it('should emit state transitions', () => {
      const subject = new Subject<string>();
      const m = createAction<string, void>(() => subject.asObservable());
      const emissions: any[] = [];

      m.$.subscribe((state) => emissions.push({ ...state }));

      m.trigger();
      subject.next('done');
      subject.complete();

      expect(emissions.length).toBeGreaterThanOrEqual(3);
      // Initial
      expect(emissions[0]).toEqual({ loading: false, data: undefined, error: undefined });
      // Loading
      expect(emissions[1].loading).toBe(true);
      // Complete
      const last = emissions[emissions.length - 1];
      expect(last.loading).toBe(false);
      expect(last.data).toBe('done');
    });
  });

  describe('success$', () => {
    it('should emit the response when an action succeeds', () => {
      const subject = new Subject<string>();
      const m = createAction<string, void>(() => subject.asObservable());

      const successes: string[] = [];
      m.success$.subscribe((val) => successes.push(val));

      m.trigger();
      expect(successes).toEqual([]);

      subject.next('done');
      subject.complete();
      expect(successes).toEqual(['done']);
    });

    it('should not emit when an action fails', () => {
      const m = createAction<string, void>(() => throwError(() => new Error('fail')));

      const successes: string[] = [];
      m.success$.subscribe((val) => successes.push(val));

      m.trigger();
      expect(successes).toEqual([]);
    });

    it('should emit once per successful trigger', () => {
      const subject1 = new Subject<string>();
      const subject2 = new Subject<string>();
      let callCount = 0;
      const m = createAction<string, void>(() =>
        (++callCount === 1 ? subject1 : subject2).asObservable(),
      );

      const successes: string[] = [];
      m.success$.subscribe((val) => successes.push(val));

      m.trigger();
      subject1.next('first');
      subject1.complete();

      m.trigger();
      subject2.next('second');
      subject2.complete();

      expect(successes).toEqual(['first', 'second']);
    });

    it('should not emit for a switch-cancelled action', () => {
      const subject1 = new Subject<string>();
      const subject2 = new Subject<string>();
      let callCount = 0;
      const m = createAction<string, number>(() =>
        (++callCount === 1 ? subject1 : subject2).asObservable(),
      );

      const successes: string[] = [];
      m.success$.subscribe((val) => successes.push(val));

      m.trigger(1);
      m.trigger(2); // cancels the first inner

      subject1.next('first'); // cancelled, must not emit
      subject1.complete();
      subject2.next('second');
      subject2.complete();

      expect(successes).toEqual(['second']);
    });
  });

  describe('payload forwarding', () => {
    it('should forward payload to factory function', () => {
      let receivedPayload: number | undefined;
      const m = createAction<string, number>((payload) => {
        receivedPayload = payload;
        return of('ok');
      });

      m.trigger(99);
      expect(receivedPayload).toBe(99);
    });
  });

  describe('factory returning EMPTY', () => {
    it('should stay in loading state when factory returns EMPTY', () => {
      const m = createAction<string, void>(() => EMPTY);

      m.trigger();
      expect(m.signal().loading).toBe(true);
      expect(m.signal().data).toBeUndefined();
      expect(m.signal().error).toBeUndefined();
    });
  });

  describe('failMessage as a function', () => {
    it('should call failMessage function with the error', () => {
      const error = new Error('something broke');
      const messageFn = vi.fn((err: any) => `Custom: ${err.message}`);
      const m = createAction<string, void>(() => throwError(() => error), messageFn);

      m.trigger();
      expect(snackBarOpen).toHaveBeenCalledWith(
        'Custom: something broke',
        'Dismiss',
        expect.objectContaining({ panelClass: 'error-theme' }),
      );
    });
  });

  describe('failMessageDuration forwarding', () => {
    it('should forward custom duration to snackbar', () => {
      const error = new Error('fail');
      const m = createAction<string, void>(() => throwError(() => error), {
        failMessage: 'Error',
        failMessageDuration: 3000,
      });

      m.trigger();
      expect(snackBarOpen).toHaveBeenCalledWith(
        expect.any(String),
        'Dismiss',
        expect.objectContaining({ duration: 3000 }),
      );
    });

    it('should use default 5000ms duration when not specified', () => {
      const error = new Error('fail');
      const m = createAction<string, void>(() => throwError(() => error));

      m.trigger();
      expect(snackBarOpen).toHaveBeenCalledWith(
        expect.any(String),
        'Dismiss',
        expect.objectContaining({ duration: 5000 }),
      );
    });
  });

  describe('multiple rapid triggers', () => {
    it('should only resolve the last of many rapid triggers', () => {
      const subjects = Array.from({ length: 5 }, () => new Subject<string>());
      let callCount = 0;
      const m = createAction<string, number>(() => {
        return subjects[callCount++]!.asObservable();
      });

      // Fire 5 triggers rapidly
      for (let i = 0; i < 5; i++) {
        m.trigger(i);
      }

      expect(m.signal().loading).toBe(true);

      // Complete earlier subjects - should all be ignored
      for (let i = 0; i < 4; i++) {
        subjects[i]!.next(`result-${i}`);
        subjects[i]!.complete();
      }
      expect(m.signal().data).toBeUndefined();
      expect(m.signal().loading).toBe(true);

      // Complete the last one
      subjects[4]!.next('result-4');
      subjects[4]!.complete();
      expect(m.signal().data).toBe('result-4');
      expect(m.signal().loading).toBe(false);
    });
  });

  describe('re-trigger after success resets to loading', () => {
    it('should transition back to loading on re-trigger', () => {
      const subject1 = new Subject<string>();
      const subject2 = new Subject<string>();
      let callCount = 0;
      const m = createAction<string, void>(() => {
        callCount++;
        return callCount === 1 ? subject1.asObservable() : subject2.asObservable();
      });

      m.trigger();
      subject1.next('first');
      subject1.complete();
      expect(m.signal().data).toBe('first');
      expect(m.signal().loading).toBe(false);

      // Re-trigger
      m.trigger();
      expect(m.signal().loading).toBe(true);

      subject2.next('second');
      subject2.complete();
      expect(m.signal().data).toBe('second');
      expect(m.signal().loading).toBe(false);
    });
  });

  describe('re-trigger after error', () => {
    it('should transition to loading and resolve after previous error', () => {
      const subject = new Subject<string>();
      let callCount = 0;
      const m = createAction<string, void>(() => {
        callCount++;
        return callCount === 1 ? throwError(() => new Error('fail')) : subject.asObservable();
      });

      m.trigger();
      expect(m.signal().error).toBeTruthy();
      expect(m.signal().loading).toBe(false);

      // Re-trigger: loading becomes true, previous error persists (scan merges partials)
      m.trigger();
      expect(m.signal().loading).toBe(true);

      subject.next('recovered');
      subject.complete();
      expect(m.signal().data).toBe('recovered');
      expect(m.signal().loading).toBe(false);
    });
  });

  describe('void payload (factory closes over external state)', () => {
    it('should work with void payload factory', () => {
      let externalState = 'initial';
      const m = createAction<string>(() => of(externalState));

      externalState = 'updated';
      m.trigger();
      expect(m.signal().data).toBe('updated');
    });
  });

  describe('trigger return value vs switchMap cancellation', () => {
    it('should NOT emit to an external subscriber when switchMap cancels the inner observable', () => {
      const subject1 = new Subject<string>();
      const subject2 = new Subject<string>();
      let callCount = 0;
      const m = createAction<string, number>(() => {
        callCount++;
        return callCount === 1 ? subject1.asObservable() : subject2.asObservable();
      });

      // Subscribe to the returned observable from the first trigger
      const firstTriggerEmissions: string[] = [];
      let firstTriggerCompleted = false;
      const returned$ = m.trigger(1);
      returned$.subscribe({
        next: (val) => firstTriggerEmissions.push(val),
        complete: () => (firstTriggerCompleted = true),
      });

      // Second trigger causes switchMap to unsubscribe from subject1 internally
      m.trigger(2);

      // Emit on the first subject — switchMap already cancelled it,
      // so this value should NOT arrive to the external subscriber
      subject1.next('first');
      subject1.complete();

      // Emit on the second subject
      subject2.next('second');
      subject2.complete();

      // The signal (driven by switchMap) should only see the second value
      expect(m.signal().data).toBe('second');

      // The external subscriber should NOT receive the first value —
      // the returned observable completes with no emissions when cancelled
      expect(firstTriggerEmissions).toEqual([]);
      expect(firstTriggerCompleted).toBe(true);
    });

    it('should emit to an external subscriber when the trigger is not cancelled', () => {
      const subject = new Subject<string>();
      const m = createAction<string, number>(() => subject.asObservable());

      const emissions: string[] = [];
      let completed = false;
      m.trigger(1).subscribe({
        next: (val) => emissions.push(val),
        complete: () => (completed = true),
      });

      subject.next('value');
      subject.complete();

      expect(emissions).toEqual(['value']);
      expect(completed).toBe(true);
      expect(m.signal().data).toBe('value');
    });
  });

  describe('strategy option', () => {
    it('should cancel previous request with switch strategy (default)', () => {
      const subject1 = new Subject<string>();
      const subject2 = new Subject<string>();
      let callCount = 0;
      const m = createAction<string, number>(() => {
        callCount++;
        return callCount === 1 ? subject1.asObservable() : subject2.asObservable();
      });

      m.trigger(1);
      m.trigger(2);

      subject1.next('first');
      subject1.complete();
      expect(m.signal().data).toBeUndefined();

      subject2.next('second');
      subject2.complete();
      expect(m.signal().data).toBe('second');
    });

    it('should ignore new requests while one is in-flight with exhaust strategy', () => {
      const subject1 = new Subject<string>();
      const subject2 = new Subject<string>();
      let callCount = 0;
      const m = runInInjectionContext(injector, () =>
        rxAction<string, number>(
          () => {
            callCount++;
            return callCount === 1 ? subject1.asObservable() : subject2.asObservable();
          },
          'Error',
          { strategy: 'exhaust' },
        ),
      );

      const trigger1Emissions: string[] = [];
      const trigger2Emissions: string[] = [];
      let trigger2Completed = false;
      m.trigger(1).subscribe((val) => trigger1Emissions.push(val));
      m.trigger(2).subscribe({
        next: (val) => trigger2Emissions.push(val),
        complete: () => (trigger2Completed = true),
      });

      // Second trigger is ignored because first is still in-flight
      // The returned observable for the second trigger completes with no emissions
      subject1.next('first');
      subject1.complete();
      expect(m.signal().data).toBe('first');
      expect(trigger1Emissions).toEqual(['first']);
      expect(trigger2Emissions).toEqual([]);
      expect(trigger2Completed).toBe(true);
    });

    it('should complete the returned observable of a dropped second trigger with exhaust strategy', () => {
      const inFlight$ = new Subject<string>();
      let callCount = 0;
      const m = runInInjectionContext(injector, () =>
        rxAction<string, void>(
          () => {
            callCount++;
            return inFlight$.asObservable();
          },
          'Error',
          { strategy: 'exhaust' },
        ),
      );

      // First trigger starts an in-flight request.
      m.trigger();
      expect(m.signal().loading).toBe(true);

      // Second trigger fires while the first is still in-flight, so exhaust
      // drops it. Its returned observable should complete with no emissions.
      const droppedEmissions: string[] = [];
      let droppedCompleted = false;
      m.trigger().subscribe({
        next: (val) => droppedEmissions.push(val),
        complete: () => (droppedCompleted = true),
      });

      // The factory only ran once — the dropped trigger never executed.
      expect(callCount).toBe(1);
      expect(droppedEmissions).toEqual([]);
      expect(droppedCompleted).toBe(true);

      // The first, in-flight request still resolves normally.
      inFlight$.next('first');
      inFlight$.complete();
      expect(m.signal().data).toBe('first');
    });

    describe('concat strategy', () => {
      it('should queue a second trigger and run it after the in-flight one (not drop it)', () => {
        const subject1 = new Subject<string>();
        const subject2 = new Subject<string>();
        let callCount = 0;
        const m = runInInjectionContext(injector, () =>
          rxAction<string, number>(
            () => (++callCount === 1 ? subject1 : subject2).asObservable(),
            'Error',
            { strategy: 'concat' },
          ),
        );

        const trigger1Emissions: string[] = [];
        let trigger1Completed = false;
        const trigger2Emissions: string[] = [];
        let trigger2Completed = false;
        m.trigger(1).subscribe({
          next: (val) => trigger1Emissions.push(val),
          complete: () => (trigger1Completed = true),
        });
        m.trigger(2).subscribe({
          next: (val) => trigger2Emissions.push(val),
          complete: () => (trigger2Completed = true),
        });

        // Only the first ran; the second is queued and must NOT be completed early.
        expect(callCount).toBe(1);
        expect(trigger2Completed).toBe(false);

        // Completing the first lets concat subscribe and run the queued second.
        subject1.next('first');
        subject1.complete();
        expect(trigger1Emissions).toEqual(['first']);
        expect(trigger1Completed).toBe(true);
        expect(callCount).toBe(2);

        subject2.next('second');
        subject2.complete();
        expect(trigger2Emissions).toEqual(['second']);
        expect(trigger2Completed).toBe(true);
        expect(m.signal().data).toBe('second');
      });

      it('should complete a queued trigger stranded by cleanup$ teardown', () => {
        const cleanup$ = new Subject<void>();
        const subject1 = new Subject<string>();
        const subject2 = new Subject<string>();
        let callCount = 0;
        const m = runInInjectionContext(injector, () =>
          rxAction<string, number>(
            () => (++callCount === 1 ? subject1 : subject2).asObservable(),
            'Error',
            { strategy: 'concat', cleanup: cleanup$ },
          ),
        );

        m.trigger(1).subscribe(); // in-flight
        const trigger2Emissions: string[] = [];
        let trigger2Completed = false;
        m.trigger(2).subscribe({
          next: (val) => trigger2Emissions.push(val),
          complete: () => (trigger2Completed = true),
        });

        // Second is queued behind the still-in-flight first.
        expect(callCount).toBe(1);
        expect(trigger2Completed).toBe(false);

        // Tear down while the second is still queued: concat discards it without
        // ever subscribing, so the flush must complete its returned observable.
        cleanup$.next();

        expect(callCount).toBe(1); // queued trigger never ran
        expect(trigger2Emissions).toEqual([]);
        expect(trigger2Completed).toBe(true);
      });

      it('should complete the in-flight trigger on cleanup$ teardown', () => {
        const cleanup$ = new Subject<void>();
        const inFlight$ = new Subject<string>();
        const m = runInInjectionContext(injector, () =>
          rxAction<string, void>(() => inFlight$.asObservable(), 'Error', {
            strategy: 'concat',
            cleanup: cleanup$,
          }),
        );

        const emissions: string[] = [];
        let completed = false;
        m.trigger().subscribe({
          next: (val) => emissions.push(val),
          complete: () => (completed = true),
        });
        expect(completed).toBe(false);

        cleanup$.next();

        // The in-flight inner is unsubscribed on teardown, completing its
        // returned observable with no further emissions.
        expect(emissions).toEqual([]);
        expect(completed).toBe(true);
      });
    });
  });

  describe('cleanup via DestroyRef', () => {
    /** A fake `DestroyRef` whose `destroy()` fires the registered onDestroy hooks. */
    function createDestroyRef() {
      const callbacks: Array<() => void> = [];
      const destroyRef = {
        onDestroy: (cb: () => void) => {
          callbacks.push(cb);
          return () => {
            const i = callbacks.indexOf(cb);
            if (i >= 0) callbacks.splice(i, 1);
          };
        },
      } as unknown as DestroyRef;
      return { destroyRef, destroy: () => callbacks.splice(0).forEach((cb) => cb()) };
    }

    it('should tear down the stream and complete pending triggers when the DestroyRef is destroyed', () => {
      const { destroyRef, destroy } = createDestroyRef();
      const subject1 = new Subject<string>();
      const subject2 = new Subject<string>();
      let callCount = 0;
      const m = runInInjectionContext(injector, () =>
        rxAction<string, number>(
          () => (++callCount === 1 ? subject1 : subject2).asObservable(),
          'Error',
          { strategy: 'concat', cleanup: destroyRef },
        ),
      );

      let streamCompleted = false;
      m.$.subscribe({ complete: () => (streamCompleted = true) });

      let trigger1Completed = false;
      m.trigger(1).subscribe({ complete: () => (trigger1Completed = true) }); // in-flight
      const trigger2Emissions: string[] = [];
      let trigger2Completed = false;
      m.trigger(2).subscribe({
        next: (val) => trigger2Emissions.push(val),
        complete: () => (trigger2Completed = true),
      }); // queued behind the in-flight first

      expect(callCount).toBe(1);
      expect(streamCompleted).toBe(false);
      expect(trigger1Completed).toBe(false);
      expect(trigger2Completed).toBe(false);

      // Destroying the ref drives the same teardown as a cleanup$ emission.
      destroy();

      // Shared stream completes (takeUntil), the in-flight trigger completes via
      // finalize, and the queued trigger is flushed without ever running.
      expect(streamCompleted).toBe(true);
      expect(trigger1Completed).toBe(true);
      expect(trigger2Completed).toBe(true);
      expect(trigger2Emissions).toEqual([]);
      expect(callCount).toBe(1);
    });
  });
});
