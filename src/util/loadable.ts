import { catchError, combineLatest, filter, map, Observable, of, pipe, scan, startWith, UnaryFunction } from 'rxjs';

export function loadable<T, E = any>(
  mapError?: (error: any) => E,
): UnaryFunction<Observable<T>, Observable<Loadable<T>>> {
  return pipe(
    map((response) => ({ data: response, loading: false, error: undefined })),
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
  // Only the last input is kept, so older responses can be garbage collected.
  let last: { input: T; output: U } | undefined;
  return pipe(
    map((incoming) => {
      if (incoming.data === undefined) {
        return incoming as unknown as Loadable<U>;
      }
      if (!last || !Object.is(last.input, incoming.data)) {
        last = { input: incoming.data, output: mapper(incoming.data) };
      }
      return {
        ...incoming,
        data: last.output,
      };
    }),
  );
}

export function mapLoadableDataFn<T, U>(
  incoming: Loadable<T>,
  mapper: (incoming: T) => U
): Loadable<U> {
  if (incoming.data === undefined) {
    return incoming as unknown as Loadable<U>;
  }
  return {
    ...incoming,
    data: mapper(incoming.data),
  };
}

export function deLoadable$<T>(loadable$: Observable<Loadable<T>>): Observable<T> {
  return loadable$.pipe(
    filter((loadable) => !loadable.loading),
    map((loadable) => {
      if (loadable.error !== undefined) {
        if (loadable.error instanceof Error) {
          throw loadable.error;
        }
        const err = loadable.error;
        const message = typeof err === 'string' ? err : (err?.message ?? JSON.stringify(err));
        throw new Error(message, { cause: err });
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
 * at least one input has errored. `data` is undefined until every input has
 * data, so its type can promise a value at every key.
 */
export function combineLoadables<T extends Record<string, Loadable<any>>>(
  loadables: T,
): Loadable<{ [K in keyof T]: T[K] extends Loadable<infer D> ? D : never }> {
  const keys = Object.keys(loadables) as (keyof T)[];
  const data = {} as { [K in keyof T]: T[K] extends Loadable<infer D> ? D : never };
  const errors = {} as { [K in keyof T]: any };
  let loading = false;
  let hasError = false;
  let hasAllData = true;

  for (const key of keys) {
    const loadable = loadables[key]!;
    if (loadable.loading) loading = true;
    if (loadable.data === undefined) hasAllData = false;
    data[key] = loadable.data;
    if (loadable.error !== undefined) {
      errors[key] = loadable.error;
      hasError = true;
    }
  }

  return {
    loading,
    data: hasAllData ? data : undefined,
    error: hasError ? errors : undefined,
  };
}

/**
 * Combines a record of observables into a single Loadable observable. Sources
 * that already emit Loadables are used as-is; plain observables are converted
 * into Loadables. The combined loadable's `data` (and `error`) is an object
 * keyed by the same keys as the input, where each value is the corresponding
 * source's data (or error). `loading` is true while any source is loading, and
 * `error` is undefined unless at least one source has errored. `data` is
 * undefined until every source has data.
 */
export function combineLoadables$<T extends Record<string, Observable<any>>>(
  sources: T,
): Observable<Loadable<{ [K in keyof T]: UnwrapLoadableSource<T[K]> }>> {
  const keys = Object.keys(sources) as (keyof T)[];
  if (keys.length === 0) {
    // combineLatest([]) completes without emitting.
    return of(combineLoadables({}) as Loadable<{ [K in keyof T]: UnwrapLoadableSource<T[K]> }>);
  }

  const streams = keys.map((key) =>
    sources[key]!.pipe(
      // A Loadable without `error` has recovered, so clear the error that scan would carry forward.
      map((value) => (isLoadable(value) ? { error: undefined, ...value } : toDataLoadable(value))),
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
