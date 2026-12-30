import { ApplicationRef, effect, Signal } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { Observable, Subject, of } from 'rxjs';
import { describe, expect, it } from 'vitest';
import { Loadable } from './loadable';
import { rxLoadable, rxShared } from './rx-shared';

type Equals<A, B> =
  (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false;

describe('rxLoadable', () => {
  it('updates the data signal after a refetch that follows a failed fetch', async () => {
    const source = new Subject<Loadable<string>>();
    const resource = rxLoadable(source);

    const appRef = TestBed.inject(ApplicationRef);
    const watcher = TestBed.runInInjectionContext(() => effect(() => resource.s()));
    appRef.tick();
    await Promise.resolve();

    source.next({ loading: false, data: 'first' });
    expect(resource.s()).toBe('first');

    source.next({ loading: false, error: new Error('boom') });
    expect(resource.s()).toBe('first');

    source.next({ loading: false, data: 'recovered' });
    expect(resource.s()).toBe('recovered');
    watcher.destroy();
  });
});

describe('rxShared', () => {
  describe('replay semantics', () => {
    it('replays the latest value to late subscribers', () => {
      const source = new Subject<number>();
      const shared = rxShared(source);

      const early: number[] = [];
      const late: number[] = [];

      shared.$.subscribe((v) => early.push(v));
      source.next(1);

      shared.$.subscribe((v) => late.push(v));

      expect(early).toStrictEqual([1]);
      expect(late).toStrictEqual([1]);

      source.next(2);

      expect(early).toStrictEqual([1, 2]);
      expect(late).toStrictEqual([1, 2]);
    });

    it('multicasts a single source subscription across consumers', () => {
      let subscribeCount = 0;
      const source = new Observable<number>((subscriber) => {
        subscribeCount += 1;
        subscriber.next(1);
      });
      const shared = rxShared(source);

      shared.$.subscribe();
      shared.$.subscribe();

      expect(subscribeCount).toBe(1);
    });

    it('resets when the ref count drops to zero and re-subscribes on the next consumer', () => {
      let subscribeCount = 0;
      const source = new Observable<number>((subscriber) => {
        subscribeCount += 1;
        subscriber.next(subscribeCount);
      });
      const shared = rxShared(source);

      const sub = shared.$.subscribe();
      expect(subscribeCount).toBe(1);

      sub.unsubscribe();

      const values: number[] = [];
      shared.$.subscribe((v) => values.push(v));

      expect(subscribeCount).toBe(2);
      expect(values).toStrictEqual([2]);
    });
  });

  describe('initialValue overload', () => {
    it('holds initialValue on the signal while dormant', () => {
      TestBed.runInInjectionContext(() => {
        const shared = rxShared(new Subject<number>(), 0);
        expect(shared.s()).toBe(0);
      });
    });

    it('signal is undefined while dormant when no initialValue is given', () => {
      TestBed.runInInjectionContext(() => {
        const shared = rxShared(new Subject<number>());
        expect(shared.s()).toBeUndefined();
      });
    });

    it('widens the signal type based on initialValue', () => {
      TestBed.runInInjectionContext(() => {
        const withoutInitial = rxShared(of(1)).s;
        const withInitial = rxShared(of(1), 0).s;
        const withoutInitialIsWidened: Equals<typeof withoutInitial, Signal<number | undefined>> = true;
        const withInitialIsNotWidened: Equals<typeof withInitial, Signal<number>> = true;

        expect(withoutInitialIsWidened).toBe(true);
        expect(withInitialIsNotWidened).toBe(true);
      });
    });
  });
});
