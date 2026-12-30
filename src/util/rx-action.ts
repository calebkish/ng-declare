import { DestroyRef, inject, signal, Signal, untracked } from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { concatMap, defer, endWith, finalize, Observable, ReplaySubject, Subject, take, tap } from 'rxjs';
import { Loadable, loadable } from './loadable';

export interface RxAction<TResponse, TPayload> {
  signal: Signal<Loadable<TResponse>>;
  trigger: (payload: TPayload) => Observable<TResponse>;
}

export interface RxActionOptions {
  /**
   * Sets the lifetime of the action. Defaults to the `DestroyRef` of the current
   * injection context, so it is required outside one.
   */
  cleanup?: DestroyRef;
}

export function rxAction<TResponse, TPayload>(
  f$: (payload: TPayload) => Observable<TResponse>,
  options: RxActionOptions = {},
): RxAction<TResponse, TPayload> {
  const cleanup = options.cleanup ?? inject(DestroyRef);
  const state = signal<Loadable<TResponse>>({ loading: false });
  const actions$ = new Subject<Observable<TResponse>>();
  const pending = new Set<ReplaySubject<TResponse>>();

  actions$.pipe(
    concatMap(action$ => action$.pipe(
      loadable(),
      // An action can complete without a value. take(2) drops this state when the
      // action already gave a value or an error after its loading state.
      endWith({ loading: false, error: undefined }),
      take(2),
    )),
    takeUntilDestroyed(cleanup),
  ).subscribe(patch => untracked(() => state.update(current => ({ ...current, ...patch }))));

  cleanup.onDestroy(() => [...pending].forEach(result$ => result$.complete()));

  return {
    signal: state.asReadonly(),
    trigger: payload => {
      const result$ = new ReplaySubject<TResponse>(1);
      pending.add(result$);
      actions$.next(defer(() => f$(payload)).pipe(
        take(1),
        tap({ next: value => result$.next(value), error: (error: unknown) => result$.error(error) }),
        finalize(() => {
          pending.delete(result$);
          result$.complete();
        }),
      ));
      return result$.asObservable();
    },
  };
}
