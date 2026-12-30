import { Signal } from '@angular/core';
import {
  catchError,
  defer,
  distinctUntilChanged,
  EMPTY,
  filter,
  map,
  merge,
  NEVER,
  Observable,
  of,
  ReplaySubject,
  scan,
  share,
  switchMap,
  tap,
  throwError,
  timer
} from 'rxjs';
import { Loadable, loadable, deLoadable$ } from './loadable';
import { toSignalRefCounted } from '../signal';

export const SECOND_MS = 1000;
export const MINUTE_MS = SECOND_MS * 60;
export const HOUR_MS = MINUTE_MS * 60;
export const DAY_MS = HOUR_MS * 24;

export interface RxQueryOptions<T> {
  $: Observable<T>;
  /**
   * `data$` emits the data of each loaded state and never errors: a failed
   * fetch is skipped, so operators chained on it cannot end the query. Use
   * `loadable$` to react to errors.
   */
  refetchOn?: (data$: Observable<T>, loadable$: Observable<Loadable<T>>) => Observable<any>;
  /**
   * Local updates to the data, for example after a mutation succeeds. An update
   * that arrives when the data is not in a loaded state is also applied to the
   * next successful response, because that response can be older than the update.
   *
   * Thus, an update can run on data that already contains its change, and it must
   * give the same result: set a value or remove by ID, but do not add an item
   * without a check for its ID. Return the same object to make no change.
   */
  patch$?: Observable<(data: T) => T>;
}

export interface RxLoadable<T> {
  loadable$: Observable<Loadable<T>>;
  $: Observable<T>;
  loadable: Signal<Loadable<T>>;
  s: Signal<T | undefined>;
}

interface QueryState<T> {
  loadable: Loadable<T>;
  pendingUpdates: Array<(data: T) => T>;
}

export function rxQuery<T>(options: RxQueryOptions<T>): RxLoadable<T> {
  const loadable$: Observable<Loadable<T>> = defer(() => {
    // refetchOn reads this per-connection stream, not the shared loadable$. If
    // it subscribed to loadable$, it would keep the ref count above zero and the
    // share would never reset.
    const state$ = new ReplaySubject<Loadable<T>>(1);
    // Not deLoadable$: that throws on an error state, and an error from a
    // callback that chains on it would end the shared loadable$ for good
    // (resetOnError is false).
    const stateData$ = state$.pipe(
      filter((l) => !l.loading && l.error === undefined),
      map((l) => l.data),
      filter((data): data is T => data !== undefined),
    );

    const fetchTrigger$ = merge(
      of(null), // initial query
      options.refetchOn ? options.refetchOn(stateData$, state$) : EMPTY,
    );

    const fetch$ = fetchTrigger$.pipe(
      switchMap(() =>
        options.$.pipe(
          catchError((e) => {
            console.error('Error when fetching query', e);
            return throwError(() => e);
          }),
          loadable(),
        ),
      ),
    );

    const initialState: QueryState<T> = { loadable: { loading: true }, pendingUpdates: [] };

    return merge(
      (options.patch$ ?? EMPTY).pipe(map((update) => (state: QueryState<T>) => applyUpdate(state, update))),
      fetch$.pipe(map((fetched) => (state: QueryState<T>) => applyFetch(state, fetched))),
      NEVER,
    ).pipe(
      scan((state, reduce) => reduce(state), initialState),
      map((state) => state.loadable),
      distinctUntilChanged(),
      // Only next: tap(state$) would treat the Subject as a TapObserver and also
      // call its subscribe() and unsubscribe().
      tap((state) => state$.next(state)),
    );
  }).pipe(
    share({
      connector: () => new ReplaySubject<Loadable<T>>(1),
      resetOnRefCountZero: () => timer(5 * SECOND_MS),
      resetOnError: false,
      resetOnComplete: false,
    }),
  );

  const data$ = deLoadable$(loadable$);
  const loadableSig = toSignalRefCounted(loadable$, { initialValue: { loading: true } });
  // Built from loadable$, not data$: data$ throws on a fetch error, which would
  // end the subscription and stop `s` from getting the data of a later refetch.
  const s = toSignalRefCounted(
    loadable$.pipe(
      map((l) => l.data),
      filter((data): data is T => data !== undefined),
    ),
  );

  return {
    loadable$,
    $: data$,
    loadable: loadableSig,
    s,
  };
}

function applyUpdate<T>(state: QueryState<T>, update: (data: T) => T): QueryState<T> {
  const { loadable, pendingUpdates } = state;
  const nextPending = isLoaded(loadable) ? pendingUpdates : [...pendingUpdates, update];
  if (loadable.data === undefined) return { loadable, pendingUpdates: nextPending };
  const data = update(loadable.data);
  return {
    loadable: Object.is(data, loadable.data) ? loadable : { ...loadable, data },
    pendingUpdates: nextPending,
  };
}

function applyFetch<T>(state: QueryState<T>, fetched: Loadable<T>): QueryState<T> {
  const loadable = { ...state.loadable, ...fetched };
  if (!isLoaded(loadable)) return { ...state, loadable };
  return {
    loadable: { ...loadable, data: state.pendingUpdates.reduce((data, update) => update(data), loadable.data) },
    pendingUpdates: [],
  };
}

function isLoaded<T>(loadable: Loadable<T>): loadable is Loadable<T> & { data: T } {
  return !loadable.loading && loadable.error === undefined && loadable.data !== undefined;
}
