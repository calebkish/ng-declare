import { Signal } from '@angular/core';
import { filter, map, Observable, ReplaySubject, share } from 'rxjs';
import { toSignalRefCounted, ToSignalRefCountedOptions } from '../signal';
import { deLoadable$, Loadable } from './loadable';
import { RxLoadable } from './rx-query';

export function rxLoadable<T>(source: Observable<Loadable<T>>): RxLoadable<T> {
  const loadable$: Observable<Loadable<T>> = source.pipe(
    share({
      connector: () => new ReplaySubject<Loadable<T>>(1),
      resetOnRefCountZero: true,
      resetOnComplete: false,
      resetOnError: false,
    }),
  );
  const data$ = deLoadable$(loadable$);
  const loadable = toSignalRefCounted(loadable$, { initialValue: { loading: true } });
  // Built from loadable$, not data$: data$ throws on an error state, which would
  // end the subscription and stop `s` from getting the data of a later refetch.
  const s = toSignalRefCounted(
    loadable$.pipe(
      filter((l) => !l.loading && l.error === undefined),
      map((l) => l.data as T),
    ),
  );
  return {
    loadable$,
    $: data$,
    loadable,
    s,
  };
}

export interface RxShared<T, S extends Signal<T | undefined> = Signal<T | undefined>> {
  $: Observable<T>;
  s: S;
}

export function rxShared<T>(source: Observable<T>): RxShared<T, Signal<T | undefined>>;
export function rxShared<T, const U extends T>(
  source: Observable<T>,
  initialValue: U,
): RxShared<T, Signal<T | U>>;
export function rxShared<T>(
  source: Observable<T>,
  initialValue?: ToSignalRefCountedOptions<T>['initialValue'],
): RxShared<T, Signal<T | undefined>> {
  const $: Observable<T> = source.pipe(
    share({
      connector: () => new ReplaySubject<T>(1),
      resetOnRefCountZero: true,
      resetOnComplete: false,
      resetOnError: false,
    }),
  );
  const s =
    initialValue === undefined
      ? toSignalRefCounted($)
      : toSignalRefCounted($, { initialValue });
  return { $, s };
}
