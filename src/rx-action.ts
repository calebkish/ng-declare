import { computed, DestroyRef, inject, signal, Signal, untracked } from '@angular/core';
import {
  concatMap,
  defer,
  exhaustMap,
  finalize,
  identity,
  isObservable,
  mergeMap,
  Observable,
  ReplaySubject,
  scan,
  shareReplay,
  startWith,
  Subject,
  switchMap,
  take,
  takeUntil,
  tap
} from 'rxjs';
import { loadable, Loadable } from '../../util/loadable';
import { snackError } from '../../util/snack-error';
import { getSnackbar } from './snackbar-ref';

export type FlattenStrategy = 'switch' | 'exhaust' | 'merge' | 'concat';

export interface RxAction<TResponse, TActionPayload = void> {
  $: Observable<Loadable<TResponse>>;
  signal: Signal<Loadable<TResponse>>;
  trigger: (payload: TActionPayload) => Observable<TResponse>;
  data: Signal<TResponse | undefined>;
  success$: Observable<TResponse>;
}

type FailMessageConfig =
  | string
  | ((error: any) => string)
  | {
      failMessage: string | ((error: any) => string);
      failMessageDuration?: number;
    };

const isConfigObject = (
  msg: FailMessageConfig,
): msg is { failMessage: string | ((error: any) => string); failMessageDuration?: number } =>
  typeof msg === 'object' && 'failMessage' in msg;

const destroyRefToObservable = (destroyRef: DestroyRef): Observable<void> =>
  new Observable<void>((subscriber) =>
    destroyRef.onDestroy(() => {
      subscriber.next();
      subscriber.complete();
    }),
  );

export function rxAction<TResponse, TActionPayload = void>(
  f$: (payload: TActionPayload) => Observable<TResponse>,
  failMessage: FailMessageConfig,
  options?: { cleanup?: Observable<any> | DestroyRef; strategy?: FlattenStrategy },
): RxAction<TResponse, TActionPayload> {
  let cleanupSource: Observable<any> | DestroyRef | undefined = options?.cleanup;
  if (!cleanupSource) {
    try {
      cleanupSource = inject(DestroyRef);
    } catch {
      cleanupSource = undefined;
    }
  }

  const cleanup$ = !cleanupSource
    ? undefined
    : isObservable(cleanupSource)
      ? cleanupSource
      : destroyRefToObservable(cleanupSource as DestroyRef);

  const resolvedFailMessage = isConfigObject(failMessage) ? failMessage.failMessage : failMessage;
  const resolvedDuration = isConfigObject(failMessage) ? failMessage.failMessageDuration : undefined;

  const initialValue: Loadable<TResponse> = {
    loading: false,
    data: undefined,
    error: undefined,
  };

  const strategy = options?.strategy ?? 'switch';
  const flattenOp =
    strategy === 'exhaust' ? exhaustMap
    : strategy === 'merge' ? mergeMap
    : strategy === 'concat' ? concatMap
    : switchMap;

  const action$$ = new Subject<Observable<TResponse>>();

  // Emits the response whenever an action settles successfully (after
  // `snackError`, before `loadable` swallows errors, so failures never emit).
  const success$ = new Subject<TResponse>();

  // Trigger result subjects that haven't settled yet. Used to complete any
  // queued-but-never-run trigger on teardown (only possible with `concat`, where
  // `takeUntil(cleanup$)` can discard a queued inner before it is ever
  // subscribed, so its `finalize` never fires — see `trigger` below).
  const pending = new Set<ReplaySubject<TResponse>>();
  cleanup$?.pipe(take(1)).subscribe(() => {
    [...pending].forEach((subject) => subject.complete());
    success$.complete();
  });

  const result$: Observable<Loadable<TResponse>> = action$$.pipe(
    flattenOp((action$) => {
      return action$.pipe(
        snackError(getSnackbar(), resolvedFailMessage, resolvedDuration),
        tap((value) => success$.next(value)),
        loadable<TResponse>(),
      );
    }),
    startWith(initialValue),
    scan((acc, patch) => ({ ...acc, ...patch }) as Loadable<TResponse>),
    cleanup$ ? takeUntil(cleanup$) : identity,
    shareReplay(1),
  );


  const state = signal<Loadable<TResponse>>(initialValue);
  const s: Signal<Loadable<TResponse>> = state.asReadonly();
  const data: Signal<TResponse | undefined> = computed(() => s().data);

  // The subscription both keeps result$ listening for incoming actions/patches
  // and synchronously reflects each emission into the signal.
  result$.subscribe((value) => untracked(() => state.set(value)));

  return {
    $: result$,
    signal: s,
    data,
    success$: success$.asObservable(),
    trigger: (payload) => {
      const triggerResult$ = new ReplaySubject<TResponse>(1);

      // Track until it settles so teardown can complete it if it never runs
      // (see `pending` above). Pruned on complete/error to bound the set.
      pending.add(triggerResult$);
      triggerResult$.subscribe({
        complete: () => pending.delete(triggerResult$),
        error: () => pending.delete(triggerResult$),
      });

      let subscribed = false;

      const action$ = new Observable<TResponse>((subscriber) => {
        subscribed = true;
        return defer(() => f$(payload))
          .pipe(
            take(1),
            tap({
              next: (val) => triggerResult$.next(val),
              error: (err) => triggerResult$.error(err),
            }),
            finalize(() => triggerResult$.complete()),
          )
          .subscribe(subscriber);
      });

      action$$.next(action$);

      // `concat` queues the action when one is already in-flight, so
      // `subscribed === false` here does NOT mean it was dropped — it will run
      // later (completing via `finalize`) or be flushed on teardown. Only
      // strategies that drop synchronously (e.g. `exhaust`) complete now.
      if (!subscribed && strategy !== 'concat') {
        // Action was dropped/ignored, don't leave the caller hanging.
        triggerResult$.complete();
      }

      return triggerResult$.asObservable();
    },
  };
}
