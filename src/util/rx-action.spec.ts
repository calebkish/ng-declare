import { DestroyRef, EnvironmentInjector, createEnvironmentInjector, runInInjectionContext } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { subscribeSpyTo } from '@hirez_io/observer-spy';
import { EMPTY, of, Subject, throwError } from 'rxjs';
import { beforeEach, describe, expect, it } from 'vitest';
import { rxAction } from './rx-action';

describe('rxAction', () => {
  let injector: EnvironmentInjector;
  let requests: { payload: string; response$: Subject<string> }[];

  function create() {
    return rxAction((payload: string) => {
      const response$ = new Subject<string>();
      requests.push({ payload, response$ });
      return response$;
    }, { cleanup: injector.get(DestroyRef) });
  }

  const payloads = () => requests.map(({ payload }) => payload);

  beforeEach(() => {
    requests = [];
    injector = createEnvironmentInjector([], TestBed.inject(EnvironmentInjector));
  });

  it('runs without a subscriber, and tracks loading and data', () => {
    const action = create();
    expect(action.signal().loading).toBe(false);

    action.trigger('a');
    expect(payloads()).toStrictEqual(['a']);
    expect(action.signal().loading).toBe(true);

    requests[0].response$.next('saved');
    expect(action.signal()).toStrictEqual({ loading: false, data: 'saved', error: undefined });
  });

  it('gives an error to the caller and the signal, and still runs later actions', () => {
    const action = create();
    const failed = subscribeSpyTo(action.trigger('a'), { expectErrors: true });
    const error = new Error('boom');

    requests[0].response$.error(error);
    expect(failed.getError()).toBe(error);
    expect(action.signal().error).toBe(error);
    expect(action.signal().loading).toBe(false);

    const saved = subscribeSpyTo(action.trigger('b'));
    requests[1].response$.next('saved');
    expect(saved.getValues()).toStrictEqual(['saved']);
    expect(action.signal().error).toBeUndefined();
  });

  it('runs actions one after the other', () => {
    const action = create();
    action.trigger('a');
    const second = subscribeSpyTo(action.trigger('b'));
    expect(payloads()).toStrictEqual(['a']);
    expect(second.receivedComplete()).toBe(false);

    requests[0].response$.next('saved');
    expect(payloads()).toStrictEqual(['a', 'b']);
  });

  it('stops loading and clears the error when an action completes without a value', () => {
    const responses = [of('saved'), throwError(() => new Error('boom')), EMPTY];
    const action = rxAction((index: number) => responses[index]!, { cleanup: injector.get(DestroyRef) });
    action.trigger(0);
    action.trigger(1);
    expect(action.signal().error).toStrictEqual(new Error('boom'));

    const empty = subscribeSpyTo(action.trigger(2));

    expect(action.signal()).toStrictEqual({ loading: false, data: 'saved', error: undefined });
    expect(empty.getValues()).toStrictEqual([]);
    expect(empty.receivedComplete()).toBe(true);
  });

  it('uses the DestroyRef of the injection context by default', () => {
    const response$ = new Subject<string>();
    const action = runInInjectionContext(injector, () => rxAction((_payload: string) => response$));
    const running = subscribeSpyTo(action.trigger('a'));
    expect(response$.observed).toBe(true);

    injector.destroy();

    expect(response$.observed).toBe(false);
    expect(running.receivedComplete()).toBe(true);
  });

  it('throws outside an injection context when cleanup is not given', () => {
    expect(() => rxAction((_payload: string) => new Subject<string>())).toThrowError(/NG0203/);
  });

  it('completes running and queued callers on cleanup', () => {
    const action = create();
    const running = subscribeSpyTo(action.trigger('a'));
    const queued = subscribeSpyTo(action.trigger('b'));

    injector.destroy();

    expect(running.receivedComplete()).toBe(true);
    expect(queued.receivedComplete()).toBe(true);
    expect(payloads()).toStrictEqual(['a']);
  });
});
