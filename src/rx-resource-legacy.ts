import { computed, DestroyRef, inject, Injector, Signal, untracked } from '@angular/core';
import { takeUntilDestroyed, toSignal } from '@angular/core/rxjs-interop';
import { merge, Observable, scan, shareReplay, startWith, Subject, switchMap } from 'rxjs';
import { loadable, Loadable } from '../../util/loadable';

export interface RxResource<T> {
  $: Observable<Loadable<T>>;
  signal: Signal<Loadable<T>>;
  refetch: () => void;
  patch: (loadable: Loadable<T>) => void;
  patchData: (data: T | undefined) => void;
}

export function rxResourceLegacy<T>(
  $: Observable<T>,
  options?: { injector?: InstanceType<typeof Injector> },
): RxResource<T> {
  const injector = options?.injector ?? inject(Injector);
  const destroyRef = injector.get(DestroyRef);

  const refetchAction$ = new Subject<void>();
  const patch$ = new Subject<Loadable<T>>();

  const result$: Observable<Loadable<T>> = merge(
    refetchAction$.pipe(
      startWith(null), // do the initial query
      switchMap(() => $.pipe(loadable())),
      scan((acc, obj) => ({ ...acc, ...obj })),
    ),
    patch$,
  ).pipe(takeUntilDestroyed(destroyRef), shareReplay(1));

  let s: Signal<Loadable<T>>;

  return {
    $: result$,
    signal: computed(() => {
      // eslint-disable-next-line @angular-eslint/no-uncalled-signals
      if (!s) {
        s = untracked(() => toSignal(result$, { requireSync: true, injector }));
      }
      return s();
    }),
    refetch: () => refetchAction$.next(),
    patch: (loadable) => patch$.next(loadable),
    patchData: (data) =>
      patch$.next({
        loading: false,
        data,
        error: undefined,
      }),
  };
}
