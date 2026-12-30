import { ApplicationRef, effect } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { NEVER, Observable, Subject, defer, map, merge, of, switchMap, throwError, timer } from 'rxjs';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Loadable } from './loadable';
import { rxQuery } from './rx-query';

describe('rxQuery', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('runs the query on first subscription', () => {
    const values: string[] = [];

    rxQuery({
      $: of('hello'),
    })
      .$ // unwrapped data stream
      .subscribe((value) => values.push(value));

    expect(values).toStrictEqual(['hello']);
  });

  it('emits loadable states for the initial fetch', () => {
    const values: Array<{
      loading: boolean;
      data?: string;
      error?: string;
    }> = [];

    rxQuery({
      $: of('hello'),
    }).loadable$.subscribe((value) => values.push(value));

    expect(values).toStrictEqual([
      { loading: true },
      {
        loading: false,
        data: 'hello',
        error: undefined,
      },
    ]);
  });

  it('does not subscribe to the fetch observable until the query is subscribed', () => {
    let fetchSubscribeCount = 0;

    rxQuery({
      $: defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      }),
    });

    expect(fetchSubscribeCount).toBe(0);
  });

  it('shares a single query stream across subscribers', () => {
    let fetchSubscribeCount = 0;

    const query = rxQuery({
      $: defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      }),
    });

    const firstValues: string[] = [];
    const secondValues: string[] = [];

    query.$.subscribe((value) => firstValues.push(value));
    query.$.subscribe((value) => secondValues.push(value));

    expect(fetchSubscribeCount).toBe(1);
    expect(firstValues).toStrictEqual(['hello']);
    expect(secondValues).toStrictEqual(['hello']);
  });

  it('creates independent streams for separate query calls', () => {
    let fetchSubscribeCount = 0;

    const createFetch$ = () =>
      defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      });

    rxQuery({
      $: createFetch$(),
    }).$.subscribe();

    rxQuery({
      $: createFetch$(),
    }).$.subscribe();

    expect(fetchSubscribeCount).toBe(2);
  });

  it('refetches when refetchOn emits', () => {
    const refetch$ = new Subject<void>();
    let fetchCount = 0;

    const values: string[] = [];

    rxQuery({
      $: defer(() => {
        fetchCount += 1;
        return of(`value-${fetchCount}`);
      }),
      refetchOn: () => refetch$,
    }).$.subscribe((value) => values.push(value));

    expect(values).toStrictEqual(['value-1']);

    refetch$.next();

    expect(values).toStrictEqual(['value-1', 'value-2']);
    expect(fetchCount).toBe(2);
  });

  it('passes current data and loadable streams to refetchOn', () => {
    const refetch$ = new Subject<void>();
    const dataValues: string[] = [];
    const loadableLoadingValues: boolean[] = [];

    rxQuery({
      $: of('hello'),
      refetchOn: (data$, loadable$) => {
        data$.subscribe((data) => dataValues.push(data));
        loadable$.subscribe((loadable) => loadableLoadingValues.push(loadable.loading));

        return refetch$;
      },
    }).$.subscribe();

    expect(dataValues).toStrictEqual(['hello']);
    expect(loadableLoadingValues).toStrictEqual([true, false]);
  });

  describe('patch$', () => {
    const append = (suffix: string) => (data: string) => data + suffix;

    function setup() {
      const patch$ = new Subject<(data: string) => string>();
      const refetch$ = new Subject<void>();
      const responses: Subject<string>[] = [];
      const values: Array<Loadable<string>> = [];
      rxQuery({
        $: defer(() => {
          const response$ = new Subject<string>();
          responses.push(response$);
          return response$;
        }),
        refetchOn: () => refetch$,
        patch$,
      }).loadable$.subscribe((value) => values.push(value));
      return { patch$, refetch$, responses, values };
    }

    it('applies each update to the latest data', () => {
      const { patch$, responses, values } = setup();
      responses[0]!.next('a');

      patch$.next(append('b'));
      patch$.next(append('c'));

      expect(values.map((value) => value.data)).toStrictEqual([undefined, 'a', 'ab', 'abc']);
    });

    it('holds updates until the data loads, then applies them in order in one emission', () => {
      const { patch$, responses, values } = setup();
      patch$.next(append('b'));
      patch$.next(append('c'));
      expect(values).toStrictEqual([{ loading: true }]);

      responses[0]!.next('a');

      expect(values).toStrictEqual([{ loading: true }, { loading: false, data: 'abc', error: undefined }]);
    });

    it('applies an update during a refetch to the current data and to the response', () => {
      const { patch$, refetch$, responses, values } = setup();
      responses[0]!.next('old');
      refetch$.next();

      patch$.next(append('!'));
      expect(values.at(-1)).toStrictEqual({ loading: true, data: 'old!', error: undefined });

      responses[1]!.next('new');
      expect(values.at(-1)).toStrictEqual({ loading: false, data: 'new!', error: undefined });
    });

    it('applies held updates to only one response', () => {
      const { patch$, refetch$, responses, values } = setup();
      patch$.next(append('!'));
      responses[0]!.next('first');

      refetch$.next();
      responses[1]!.next('second');

      expect(values.at(-1)?.data).toBe('second');
    });

    it('keeps held updates when the fetch fails, for the next success', () => {
      vi.spyOn(console, 'error').mockImplementation(() => {});
      const { patch$, refetch$, responses, values } = setup();
      patch$.next(append('b'));
      responses[0]!.error(new Error('boom'));
      expect(values.at(-1)).toStrictEqual({ loading: false, error: new Error('boom') });
      patch$.next(append('c'));

      refetch$.next();
      responses[1]!.next('a');

      expect(values.at(-1)).toStrictEqual({ loading: false, data: 'abc', error: undefined });
    });

    it('applies an update after a failed refetch to the current data and to the next response', () => {
      vi.spyOn(console, 'error').mockImplementation(() => {});
      const { patch$, refetch$, responses, values } = setup();
      responses[0]!.next('old');
      refetch$.next();
      responses[1]!.error(new Error('boom'));

      patch$.next(append('!'));
      expect(values.at(-1)).toStrictEqual({ loading: false, data: 'old!', error: new Error('boom') });

      refetch$.next();
      responses[2]!.next('new');
      expect(values.at(-1)).toStrictEqual({ loading: false, data: 'new!', error: undefined });
    });

    it('does not emit when an update returns the same data', () => {
      const { patch$, responses, values } = setup();
      responses[0]!.next('a');
      const emitted = values.length;

      patch$.next((data) => data);

      expect(values.length).toBe(emitted);
    });
  });

  it('emits errors through loadable$ when fetch fails', () => {
    const consoleErrorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});

    const values: Array<{
      loading: boolean;
      data?: string;
      error?: any;
    }> = [];

    rxQuery({
      $: throwError(() => new Error('boom')),
    }).loadable$.subscribe((value) => values.push(value));

    expect(values).toStrictEqual([
      { loading: true },
      {
        loading: false,
        error: expect.objectContaining({ message: 'boom' }),
      },
    ]);

    expect(consoleErrorSpy).toHaveBeenCalled();
  });

  it('throws from the unwrapped data stream when loadable has an error', () => {
    const consoleErrorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});

    const errors: Error[] = [];

    rxQuery({
      $: throwError(() => new Error('boom')),
    }).$.subscribe({
      error: (error) => errors.push(error),
    });

    expect(errors.length).toBe(1);
    expect(errors[0]?.message).toBe('boom');
  });

  it('replays the latest loadable value to later subscribers while shared', () => {
    const query = rxQuery({
      $: of('hello'),
    });

    const firstValues: string[] = [];
    const secondValues: string[] = [];

    query.$.subscribe((value) => firstValues.push(value));
    query.$.subscribe((value) => secondValues.push(value));

    expect(firstValues).toStrictEqual(['hello']);
    expect(secondValues).toStrictEqual(['hello']);
  });

  it('keeps the shared query alive for the reset grace period', () => {
    let fetchSubscribeCount = 0;

    const query = rxQuery({
      $: defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      }),
    });

    const firstSubscription = query.$.subscribe();
    firstSubscription.unsubscribe();

    vi.advanceTimersByTime(4000);

    const secondSubscription = query.$.subscribe();
    secondSubscription.unsubscribe();

    expect(fetchSubscribeCount).toBe(1);
  });

  it('resets the shared query after the reset grace period', () => {
    let fetchSubscribeCount = 0;

    const query = rxQuery({
      $: defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      }),
    });

    const firstSubscription = query.$.subscribe();
    firstSubscription.unsubscribe();

    vi.advanceTimersByTime(5000);

    const secondSubscription = query.$.subscribe();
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

    rxQuery({
      $: defer(() => {
        fetchCount += 1;
        return of(`value-${fetchCount}`);
      }),
      refetchOn: () => refetch$,
    }).loadable$.subscribe((value) => values.push(value));

    expect(values).toStrictEqual([
      { loading: true },
      { loading: false, data: 'value-1', error: undefined },
    ]);

    refetch$.next();

    expect(values).toStrictEqual([
      { loading: true },
      { loading: false, data: 'value-1', error: undefined },
      { loading: true, data: 'value-1', error: undefined },
      { loading: false, data: 'value-2', error: undefined },
    ]);
  });

  it('resets after the grace period when refetchOn reads the data streams', () => {
    let fetchSubscribeCount = 0;

    const query = rxQuery({
      $: defer(() => {
        fetchSubscribeCount += 1;
        return of('hello');
      }),
      refetchOn: (data$, loadable$) => merge(data$, loadable$).pipe(switchMap(() => NEVER)),
    });

    query.$.subscribe().unsubscribe();

    vi.advanceTimersByTime(5000);

    query.$.subscribe().unsubscribe();

    expect(fetchSubscribeCount).toBe(2);
  });

  it('keeps loadable$ alive when refetchOn chains on data$ and a refetch fails', () => {
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const manualRefetch$ = new Subject<void>();
    const results: Array<string | Error> = ['d1', new Error('transient'), 'd3'];
    let fetchCount = 0;

    const values: Array<Loadable<string>> = [];
    const errors: unknown[] = [];

    rxQuery({
      $: defer(() => {
        const result = results[fetchCount++]!;
        return result instanceof Error ? throwError(() => result) : of(result);
      }),
      refetchOn: (data$) => merge(data$.pipe(switchMap(() => timer(20))), manualRefetch$),
    }).loadable$.subscribe({
      next: (value) => values.push(value),
      error: (error) => errors.push(error),
    });

    vi.advanceTimersByTime(20);

    expect(errors).toStrictEqual([]);
    expect(values.at(-1)).toStrictEqual(
      expect.objectContaining({ loading: false, error: expect.objectContaining({ message: 'transient' }) }),
    );

    manualRefetch$.next();

    expect(errors).toStrictEqual([]);
    expect(values.at(-1)).toStrictEqual({ loading: false, data: 'd3', error: undefined });
  });

  it('updates the data signal after a refetch that follows a failed fetch', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const refetch$ = new Subject<void>();
    let fetchCount = 0;

    const query = rxQuery({
      $: defer(() => {
        fetchCount += 1;
        return fetchCount === 1 ? throwError(() => new Error('boom')) : of('recovered');
      }),
      refetchOn: () => refetch$,
    });

    const appRef = TestBed.inject(ApplicationRef);
    const watcher = TestBed.runInInjectionContext(() => effect(() => query.s()));
    appRef.tick();
    await Promise.resolve();

    expect(fetchCount).toBe(1);
    expect(query.s()).toBeUndefined();

    refetch$.next();

    expect(query.s()).toBe('recovered');
    watcher.destroy();
  });
});
