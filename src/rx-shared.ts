import { Signal } from '@angular/core';
import { Observable, ReplaySubject, share } from 'rxjs';
import { toSignalRefCounted, ToSignalRefCountedOptions } from '../../../lib';
import { deLoadable, Loadable } from '../../util/loadable';
import { RxLoadable } from './rx-resource';

export function rxLoadable<T>(source: Observable<Loadable<T>>): RxLoadable<T> {
  const loadable$: Observable<Loadable<T>> = source.pipe(
    share({
      connector: () => new ReplaySubject<Loadable<T>>(1),
      resetOnRefCountZero: true,
      resetOnComplete: false,
      resetOnError: false,
    }),
  );
  const data$ = deLoadable(loadable$);
  const loadable = toSignalRefCounted(loadable$, { initialValue: { loading: true } });
  const s = toSignalRefCounted(data$);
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
