import { Signal } from '@angular/core';
import {
  catchError,
  defer,
  EMPTY,
  map,
  merge,
  NEVER,
  Observable,
  of,
  ReplaySubject,
  scan,
  share,
  switchMap,
  throwError,
  timer
} from 'rxjs';
import { toSignalRefCounted } from '../../../lib/to-signal-ref-counted';
import { deLoadable as deLoadable$, loadable, Loadable, toDataLoadable } from '../../util/loadable';

export const SECOND_MS = 1000;
export const MINUTE_MS = SECOND_MS * 60;
export const HOUR_MS = MINUTE_MS * 60;
export const DAY_MS = HOUR_MS * 24;

export interface RxResourceOptions<T> {
  $: Observable<T>;
  refetchOn?: (data$: Observable<T>, loadable$: Observable<Loadable<T>>) => Observable<any>;
  patchOn?: (data$: Observable<T>, loadable$: Observable<Loadable<T>>) => Observable<T>;
}

export interface RxLoadable<T> {
  loadable$: Observable<Loadable<T>>;
  $: Observable<T>;
  loadable: Signal<Loadable<T>>;
  s: Signal<T | undefined>;
}

export function rxResource<T>(options: RxResourceOptions<T>): RxLoadable<T> {
  const loadable$: Observable<Loadable<T>> = defer(() => {
    const data$ = deLoadable$(loadable$);

    const patch$ = options.patchOn
      ? options.patchOn(data$, loadable$).pipe(map((data) => toDataLoadable(data)))
      : EMPTY;

    const fetchTrigger$ = merge(
      of(null), // initial query
      options.refetchOn ? options.refetchOn(data$, loadable$) : EMPTY,
    );

    const fetch$ = fetchTrigger$.pipe(
      switchMap(() =>
        options.$.pipe(
          catchError((e) => {
            console.error('Error when fetching resource', e);
            return throwError(() => e);
          }),
          loadable(),
        ),
      ),
    );

    return merge(patch$, fetch$, NEVER);
  }).pipe(
    scan((acc, patch) => ({ ...acc, ...patch }) as Loadable<T>),
    share({
      connector: () => new ReplaySubject<Loadable<T>>(1),
      resetOnRefCountZero: () => timer(5 * SECOND_MS),
      resetOnError: false,
      resetOnComplete: false,
    }),
  );

  const data$ = deLoadable$(loadable$);
  const loadableSig = toSignalRefCounted(loadable$, { initialValue: { loading: true } });
  const s = toSignalRefCounted(data$);

  return {
    loadable$,
    $: data$,
    loadable: loadableSig,
    s,
  };
}
