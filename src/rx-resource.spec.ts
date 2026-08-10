import { Observable, Subject, defer, map, of, throwError } from 'rxjs';
import { vi } from 'vitest';
import { rxResource } from './rx-resource';

describe('rxResource', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('fetches the resource on first subscription', () => {
    const values: string[] = [];

    rxResource({
      $: of('hello'),
    })
      .$ // unwrapped data stream
      .subscribe((value) => values.push(value));

    expect(values).toEqual(['hello']);
  });

  it('emits loadable states for the initial fetch', () => {
    const values: Array<{
      loading: boolean;
      data?: string;
      error?: string;
    }> = [];

    rxResource({
      $: of('hello'),
    }).loadable$.subscribe((value) => values.push(value));

    expect(values).toEqual([
      {
        loading: true,
        data: undefined,
        error: undefined,
      },
      {
        loading: false,
        data: 'hello',
        error: undefined,
      },
    ]);
  });

  it('does not subscribe to the fetch observable until the resource is subscribed', () => {
    let fetchSubscribeCount = 0;

    rxResource({
      $: defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      }),
    });

    expect(fetchSubscribeCount).toBe(0);
  });

  it('shares a single resource stream across subscribers', () => {
    let fetchSubscribeCount = 0;

    const resource = rxResource({
      $: defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      }),
    });

    const firstValues: string[] = [];
    const secondValues: string[] = [];

    resource.$.subscribe((value) => firstValues.push(value));
    resource.$.subscribe((value) => secondValues.push(value));

    expect(fetchSubscribeCount).toBe(1);
    expect(firstValues).toEqual(['hello']);
    expect(secondValues).toEqual(['hello']);
  });

  it('creates independent streams for separate resource calls', () => {
    let fetchSubscribeCount = 0;

    const createFetch$ = () =>
      defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      });

    rxResource({
      $: createFetch$(),
    }).$.subscribe();

    rxResource({
      $: createFetch$(),
    }).$.subscribe();

    expect(fetchSubscribeCount).toBe(2);
  });

  it('refetches when refetchOn emits', () => {
    const refetch$ = new Subject<void>();
    let fetchCount = 0;

    const values: string[] = [];

    rxResource({
      $: defer(() => {
        fetchCount += 1;
        return of(`value-${fetchCount}`);
      }),
      refetchOn: () => refetch$,
    }).$.subscribe((value) => values.push(value));

    expect(values).toEqual(['value-1']);

    refetch$.next();

    expect(values).toEqual(['value-1', 'value-2']);
    expect(fetchCount).toBe(2);
  });

  it('passes current data and loadable streams to refetchOn', () => {
    const refetch$ = new Subject<void>();
    const dataValues: string[] = [];
    const loadableLoadingValues: boolean[] = [];

    rxResource({
      $: of('hello'),
      refetchOn: (data$, loadable$) => {
        data$.subscribe((data) => dataValues.push(data));
        loadable$.subscribe((loadable) => loadableLoadingValues.push(loadable.loading));

        return refetch$;
      },
    }).$.subscribe();

    expect(dataValues).toEqual(['hello']);
    expect(loadableLoadingValues).toEqual([true, false]);
  });

  it('patches current data when patchOn emits', () => {
    const patch$ = new Subject<string>();
    const values: string[] = [];

    rxResource({
      $: of('initial'),
      patchOn: () => patch$,
    }).$.subscribe((value) => values.push(value));

    expect(values).toEqual(['initial']);

    patch$.next('patched');

    expect(values).toEqual(['initial', 'patched']);
  });

  it('patches using the latest data stream', () => {
    const patchTrigger$ = new Subject<void>();
    const values: string[][] = [];

    rxResource({
      $: of(['a', 'b', 'c']),
      patchOn: (data$) =>
        new Observable<string[]>((subscriber) => {
          const dataSubscription = data$.subscribe((currentData) => {
            const triggerSubscription = patchTrigger$.subscribe(() => {
              subscriber.next(currentData.filter((item) => item !== 'b'));
            });

            return () => triggerSubscription.unsubscribe();
          });

          return () => dataSubscription.unsubscribe();
        }),
    }).$.subscribe((value) => values.push(value));

    expect(values).toEqual([['a', 'b', 'c']]);

    patchTrigger$.next();

    expect(values).toEqual([
      ['a', 'b', 'c'],
      ['a', 'c'],
    ]);
  });

  it('emits errors through loadable$ when fetch fails', () => {
    const consoleErrorSpy = vi.spyOn(console, 'error').mockImplementation(() => undefined);

    const values: Array<{
      loading: boolean;
      data?: string;
      error?: any;
    }> = [];

    rxResource({
      $: throwError(() => new Error('boom')),
    }).loadable$.subscribe((value) => values.push(value));

    expect(values).toEqual([
      {
        loading: true,
        data: undefined,
        error: undefined,
      },
      {
        loading: false,
        data: undefined,
        error: expect.objectContaining({ message: 'boom' }),
      },
    ]);

    expect(consoleErrorSpy).toHaveBeenCalled();

    consoleErrorSpy.mockRestore();
  });

  it('throws from the unwrapped data stream when loadable has an error', () => {
    const consoleErrorSpy = vi.spyOn(console, 'error').mockImplementation(() => undefined);

    const errors: Error[] = [];

    rxResource({
      $: throwError(() => new Error('boom')),
    }).$.subscribe({
      error: (error) => errors.push(error),
    });

    expect(errors).toHaveLength(1);
    expect(errors[0]?.message).toBe('boom');

    consoleErrorSpy.mockRestore();
  });

  it('replays the latest loadable value to later subscribers while shared', () => {
    const resource = rxResource({
      $: of('hello'),
    });

    const firstValues: string[] = [];
    const secondValues: string[] = [];

    resource.$.subscribe((value) => firstValues.push(value));
    resource.$.subscribe((value) => secondValues.push(value));

    expect(firstValues).toEqual(['hello']);
    expect(secondValues).toEqual(['hello']);
  });

  it('keeps the shared resource alive for the reset grace period', () => {
    let fetchSubscribeCount = 0;

    const resource = rxResource({
      $: defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      }),
    });

    const firstSubscription = resource.$.subscribe();
    firstSubscription.unsubscribe();

    vi.advanceTimersByTime(4000);

    const secondSubscription = resource.$.subscribe();
    secondSubscription.unsubscribe();

    expect(fetchSubscribeCount).toBe(1);
  });

  it('resets the shared resource after the reset grace period', () => {
    let fetchSubscribeCount = 0;

    const resource = rxResource({
      $: defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      }),
    });

    const firstSubscription = resource.$.subscribe();
    firstSubscription.unsubscribe();

    vi.advanceTimersByTime(5000);

    const secondSubscription = resource.$.subscribe();
    secondSubscription.unsubscribe();

    expect(fetchSubscribeCount).toBe(2);
  });

  it('emits loading state during refetch', () => {
    const refetch$ = new Subject<void>();
    let fetchCount = 0;

    const values: Array<{
      loading: boolean;
      data?: string;
      error?: string;
    }> = [];

    rxResource({
      $: defer(() => {
        fetchCount += 1;
        return of(`value-${fetchCount}`);
      }),
      refetchOn: () => refetch$,
    }).loadable$.subscribe((value) => values.push(value));

    expect(values).toEqual([
      { loading: true, data: undefined, error: undefined },
      { loading: false, data: 'value-1', error: undefined },
    ]);

    refetch$.next();

    expect(values).toEqual([
      { loading: true, data: undefined, error: undefined },
      { loading: false, data: 'value-1', error: undefined },
      { loading: true, data: 'value-1', error: undefined },
      { loading: false, data: 'value-2', error: undefined },
    ]);
  });

  it('passes current loadable$ to patchOn', () => {
    const patchTrigger$ = new Subject<void>();
    const loadableValues: Array<{ loading: boolean; data?: string }> = [];

    rxResource({
      $: of('initial'),
      patchOn: (_data$, loadable$) => {
        loadable$.subscribe((l) => loadableValues.push({ loading: l.loading, data: l.data }));
        return patchTrigger$.pipe(map(() => 'patched'));
      },
    }).$.subscribe();

    expect(loadableValues).toEqual([
      { loading: true, data: undefined },
      { loading: false, data: 'initial' },
    ]);
  });
});
