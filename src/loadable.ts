import { catchError, combineLatest, filter, map, Observable, of, pipe, scan, startWith, UnaryFunction } from 'rxjs';

export function loadable<T, E = any>(
  mapError?: (error: any) => E,
): UnaryFunction<Observable<T>, Observable<Loadable<T>>> {
  return pipe(
    map((response) => ({ data: response, loading: false })),
    catchError((error) =>
      of({
        error: mapError ? mapError(error) : error,
        loading: false,
      }),
    ),
    startWith({ loading: true }),
    scan((acc, obj) => ({ ...acc, ...obj })),
  );
}

export interface Loadable<T> {
  loading: boolean;
  data?: T;
  error?: any;
}

export function mapLoadableData<T, U>(
  mapper: (incoming: T) => U
): UnaryFunction<Observable<Loadable<T>>, Observable<Loadable<U>>> {
  const memo = singleArgMemo();
  return pipe(
    map((incoming) => {
      if (incoming.data === undefined) {
        return incoming as unknown as Loadable<U>;
      }
      // Don't re-map data if it hasn't changed
      const data = memo(mapper)(incoming.data);
      return {
        ...incoming,
        data,
      };
    }),
  );
}

export function mapLoadableDataFn<T, U>(
  incoming: Loadable<T>,
  mapper: (incoming: T) => U
): Loadable<U> {
  const memo = singleArgMemo();
  if (incoming.data === undefined) {
    return incoming as unknown as Loadable<U>;
  }
  // Don't re-map data if it hasn't changed
  const data = memo(mapper)(incoming.data);
  return {
    ...incoming,
    data,
  };
}

function singleArgMemo() {
  const cache = new Map<any, any>();
  return <T, U>(fn: (arg: T) => U) => (arg: T): U => {
    if (cache.has(arg)) {
      return cache.get(arg);
    }
    const result = fn(arg);
    cache.set(arg, result);
    return result;
  };
}

export function deLoadable<T>(loadable$: Observable<Loadable<T>>): Observable<T> {
  return loadable$.pipe(
    filter((loadable) => !loadable.loading),
    map((loadable) => {
      if (loadable.error) {
        throw loadable.error instanceof Error ? loadable.error : new Error(loadable.error);
      }

      return loadable.data;
    }),
    filter((data): data is T => data !== undefined),
  );
}

export function toDataLoadable<T>(data: T): Loadable<T> {
  return {
    loading: false,
    data,
    error: undefined,
  };
}

type UnwrapLoadableSource<S> =
  S extends Observable<Loadable<infer D>> ? D :
  S extends Observable<infer D> ? D :
  never;

function isLoadable(value: unknown): value is Loadable<unknown> {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as Loadable<unknown>).loading === 'boolean'
  );
}

/**
 * Combines a record of Loadables into a single Loadable. The combined
 * loadable's `data` (and `error`) is an object keyed by the same keys as the
 * input, where each value is the corresponding loadable's data (or error).
 * `loading` is true while any input is loading, and `error` is undefined unless
 * at least one input has errored.
 */
export function combineLoadables<T extends Record<string, Loadable<any>>>(
  loadables: T,
): Loadable<{ [K in keyof T]: T[K] extends Loadable<infer D> ? D : never }> {
  const keys = Object.keys(loadables) as (keyof T)[];
  const data = {} as { [K in keyof T]: T[K] extends Loadable<infer D> ? D : never };
  const errors = {} as { [K in keyof T]: any };
  let loading = false;
  let hasError = false;

  for (const key of keys) {
    const loadable = loadables[key]!;
    if (loadable.loading) loading = true;
    data[key] = loadable.data;
    if (loadable.error !== undefined) {
      errors[key] = loadable.error;
      hasError = true;
    }
  }

  return {
    loading,
    data,
    error: hasError ? errors : undefined,
  };
}

/**
 * Combines a record of observables into a single Loadable observable. Sources
 * that already emit Loadables are used as-is; plain observables are converted
 * into Loadables. The combined loadable's `data` (and `error`) is an object
 * keyed by the same keys as the input, where each value is the corresponding
 * source's data (or error). `loading` is true while any source is loading, and
 * `error` is undefined unless at least one source has errored.
 */
export function combineLoadables$<T extends Record<string, Observable<any>>>(
  sources: T,
): Observable<Loadable<{ [K in keyof T]: UnwrapLoadableSource<T[K]> }>> {
  const keys = Object.keys(sources) as (keyof T)[];

  const streams = keys.map((key) =>
    sources[key]!.pipe(
      map((value) => (isLoadable(value) ? value : toDataLoadable(value))),
      catchError((error) => of({ loading: false, error } as Loadable<unknown>)),
      startWith({ loading: true } as Loadable<unknown>),
      scan((acc, obj) => ({ ...acc, ...obj })),
    ),
  );

  return combineLatest(streams).pipe(
    map((loadables) => {
      const record = {} as { [K in keyof T]: Loadable<UnwrapLoadableSource<T[K]>> };
      loadables.forEach((loadable, index) => {
        record[keys[index]!] = loadable as Loadable<UnwrapLoadableSource<T[typeof keys[number]]>>;
      });
      return combineLoadables(record) as Loadable<{ [K in keyof T]: UnwrapLoadableSource<T[K]> }>;
    }),
  );
}
