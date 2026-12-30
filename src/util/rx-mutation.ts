import { Observable, shareReplay, Subject, tap } from 'rxjs';
import { loadable, Loadable } from './loadable';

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
   * Note: both the mutation result `T` and the `getMutation` args are sent
   * through the channel and must be structured-cloneable.
   */
  broadcastKey?: string;
}

/**
 * A mutation success, carrying both the mutation result and the args the
 * mutation was invoked with via `getMutation`. The args let consumers filter
 * `success$` down to the successes they care about (e.g. a single entity id).
 */
export interface RxMutationSuccess<T, TArgs extends unknown[]> {
  data: T;
  args: TArgs;
}

export interface RxMutationStore<T, TArgs extends unknown[]> {
  success$: Observable<RxMutationSuccess<T, TArgs>>;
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

  const success$ = new Subject<RxMutationSuccess<T, TArgs>>();

  let broadcast: ((success: RxMutationSuccess<T, TArgs>) => void) | undefined;
  if (options?.broadcastKey) {
    const channel = new BroadcastChannel(`rx-mutation:${options.broadcastKey}`);
    // Inbound: a success from another context feeds our own success$.
    // BroadcastChannel never echoes to the posting context, so there is no
    // self-loop and remote events are never re-broadcast.
    channel.addEventListener('message', (event) => {
      success$.next(event.data as RxMutationSuccess<T, TArgs>);
    });
    broadcast = (success) => channel.postMessage(success);
  }

  return {
    success$,
    getMutation: (...args: TArgs): RxMutation<T> => {
      const mutation$ = factory
        ? factory(...args)
        : (args[0] as unknown as RxMutationOptions<T>).mutation$;
      return createMutation<T, TArgs>(mutation$, args, success$, broadcast);
    },
  };
}

function createMutation<T, TArgs extends unknown[]>(
  mutation$: Observable<T>,
  args: TArgs,
  mutationSuccess$: Subject<RxMutationSuccess<T, TArgs>>,
  broadcast?: (success: RxMutationSuccess<T, TArgs>) => void,
): RxMutation<T> {
  const sharedMutation$ = mutation$.pipe(
    tap((result) => {
      const success: RxMutationSuccess<T, TArgs> = { data: result, args };
      mutationSuccess$.next(success);
      broadcast?.(success);
    }),
    shareReplay({ bufferSize: 1, refCount: true }),
  );

  return {
    loadable$: sharedMutation$.pipe(loadable()),
    $: sharedMutation$,
  };
}
