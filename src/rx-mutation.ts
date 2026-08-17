import { Observable, shareReplay, Subject, tap } from 'rxjs';
import { loadable, Loadable } from '../../util/loadable';

export interface RxMutationOptions<T> {
  mutation$: Observable<T>;
}

export interface RxMutationStore<T, TArgs extends unknown[]> {
  success$: Observable<{ data: T }>;
  getMutation: (...args: TArgs) => RxMutation<T>;
}

export interface RxMutation<T> {
  loadable$: Observable<Loadable<T>>;
  $: Observable<T>;
}

export function rxMutationStore<T, TArgs extends unknown[]>(
  factory: (...args: TArgs) => Observable<T>,
): RxMutationStore<T, TArgs>;
export function rxMutationStore<T>(): RxMutationStore<T, [RxMutationOptions<T>]>;
export function rxMutationStore<T, TArgs extends unknown[]>(factory?: (...args: TArgs) => Observable<T>) {
  const success$ = new Subject<{ data: T }>();

  return {
    success$,
    getMutation: (...args: TArgs): RxMutation<T> => {
      const mutation$ = factory
        ? factory(...args)
        : (args[0] as unknown as RxMutationOptions<T>).mutation$;
      return createMutation<T>({ mutation$ }, success$);
    },
  };
}

function createMutation<T>(
  { mutation$ }: RxMutationOptions<T>,
  mutationSuccess$: Subject<{ data: T }>,
): RxMutation<T> {
  const sharedMutation$ = mutation$.pipe(
    tap((result) => mutationSuccess$.next({ data: result })),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  return {
    loadable$: sharedMutation$.pipe(loadable()),
    $: sharedMutation$,
  };
}
