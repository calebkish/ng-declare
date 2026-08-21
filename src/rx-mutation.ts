import { Observable, shareReplay, Subject, tap } from 'rxjs';
import { loadable, Loadable } from '../../util/loadable';

export interface RxMutationOptions<T> {
  mutation$: Observable<T>;
}

export interface RxMutationStoreOptions {
  /**
   * When set, mutation successes are relayed across all browsing contexts
   * (windows, tabs, etc) that use the same key via a `BroadcastChannel`. A
   * success in one context is pushed into every other context's `success$`,
   * so consumers that refetch on `success$` stay in sync cross-tab.
   *
   * Note: the mutation result `T` is sent through the channel and must be
   * structured-cloneable.
   */
  broadcastKey?: string;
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
  options?: RxMutationStoreOptions,
): RxMutationStore<T, TArgs>;
export function rxMutationStore<T>(
  options?: RxMutationStoreOptions,
): RxMutationStore<T, [RxMutationOptions<T>]>;
export function rxMutationStore<T, TArgs extends unknown[]>(
  factoryOrOptions?: ((...args: TArgs) => Observable<T>) | RxMutationStoreOptions,
  maybeOptions?: RxMutationStoreOptions,
) {
  const factory =
    typeof factoryOrOptions === 'function' ? factoryOrOptions : undefined;
  const options =
    typeof factoryOrOptions === 'function' ? maybeOptions : factoryOrOptions;

  const success$ = new Subject<{ data: T }>();

  let broadcast: ((data: T) => void) | undefined;
  if (options?.broadcastKey) {
    const channel = new BroadcastChannel(`rx-mutation:${options.broadcastKey}`);
    // Inbound: a success from another context feeds our own success$.
    // BroadcastChannel never echoes to the posting context, so there is no
    // self-loop and remote events are never re-broadcast.
    channel.addEventListener('message', (event) => {
      success$.next(event.data as { data: T });
    });
    broadcast = (data) => channel.postMessage({ data });
  }

  return {
    success$,
    getMutation: (...args: TArgs): RxMutation<T> => {
      const mutation$ = factory
        ? factory(...args)
        : (args[0] as unknown as RxMutationOptions<T>).mutation$;
      return createMutation<T>(mutation$, success$, broadcast);
    },
  };
}

function createMutation<T>(
  mutation$: Observable<T>,
  mutationSuccess$: Subject<{ data: T }>,
  broadcast?: (data: T) => void,
): RxMutation<T> {
  const sharedMutation$ = mutation$.pipe(
    tap((result) => {
      mutationSuccess$.next({ data: result });
      broadcast?.(result);
    }),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  return {
    loadable$: sharedMutation$.pipe(loadable()),
    $: sharedMutation$,
  };
}
