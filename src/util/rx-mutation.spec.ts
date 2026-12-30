import { defer, of, throwError } from 'rxjs';
import { describe, expect, it } from 'vitest';
import { rxMutationStore } from './rx-mutation';

describe('rxMutationStore', () => {
  it('emits action results from the raw action stream', () => {
    const actionStore = rxMutationStore(() => of('created'));
    const action = actionStore.getMutation();

    const values: string[] = [];

    action.$.subscribe((value) => values.push(value));

    expect(values).toStrictEqual(['created']);
  });

  it('emits action success events when the action succeeds', () => {
    const actionStore = rxMutationStore(() => of('created'));
    const successValues: Array<{ data: string; args: unknown[] }> = [];

    actionStore.success$.subscribe((value) => successValues.push(value));

    const action = actionStore.getMutation();

    action.$.subscribe();

    expect(successValues).toStrictEqual([{ data: 'created', args: [] }]);
  });

  it('exposes the getMutation args on success events', () => {
    const actionStore = rxMutationStore((_id: string, _count: number) => of('created'));
    const successValues: Array<{ data: string; args: [string, number] }> = [];

    actionStore.success$.subscribe((value) => successValues.push(value));

    const action = actionStore.getMutation('abc', 7);

    action.$.subscribe();

    expect(successValues).toStrictEqual([{ data: 'created', args: ['abc', 7] }]);
  });

  it('wraps action results in loadable state', () => {
    const actionStore = rxMutationStore(() => of('created'));
    const action = actionStore.getMutation();

    const values: Array<{
      loading: boolean;
      data?: string;
      error?: string;
    }> = [];

    action.loadable$.subscribe((value) => values.push(value));

    expect(values).toStrictEqual([
      {
        loading: true,
      },
      {
        loading: false,
        data: 'created',
        error: undefined,
      },
    ]);
  });

  it('shares action execution between $ and loadable$', () => {
    let actionSubscribeCount = 0;
    const actionStore = rxMutationStore(() =>
      defer(() => {
        actionSubscribeCount += 1;
        return of('created');
      }),
    );

    const action = actionStore.getMutation();

    const rawValues: string[] = [];
    const loadableValues: string[] = [];
    const successValues: Array<{ data: string; args: unknown[] }> = [];

    actionStore.success$.subscribe((value) => successValues.push(value));

    action.$.subscribe((value: string) => rawValues.push(value));

    action.loadable$.subscribe((loadable: { data?: string }) => {
      if (loadable.data) {
        loadableValues.push(loadable.data);
      }
    });

    expect(actionSubscribeCount).toBe(1);
    expect(rawValues).toStrictEqual(['created']);
    expect(loadableValues).toStrictEqual(['created']);
    expect(successValues).toStrictEqual([{ data: 'created', args: [] }]);
  });

  it('does not emit action success when the action fails', () => {
    const actionStore = rxMutationStore(() => throwError(() => new Error('boom')));
    const successValues: Array<{ data: string; args: unknown[] }> = [];
    const errors: Error[] = [];

    actionStore.success$.subscribe((value) => successValues.push(value));

    const action = actionStore.getMutation();

    action.$.subscribe({
      error: (error: Error) => errors.push(error),
    });

    expect(successValues).toStrictEqual([]);
    expect(errors).toHaveLength(1);
    expect(errors[0]?.message).toBe('boom');
  });

  it('emits error through loadable$ when the action fails', () => {
    const actionStore = rxMutationStore(() => throwError(() => new Error('boom')));
    const values: Array<{
      loading: boolean;
      data?: string;
      error?: any;
    }> = [];

    const action = actionStore.getMutation();

    action.loadable$.subscribe((value: { loading: boolean; data?: string; error?: any }) =>
      values.push(value),
    );

    expect(values).toStrictEqual([
      {
        loading: true,
      },
      {
        loading: false,
        error: expect.objectContaining({ message: 'boom' }),
      },
    ]);
  });

  it('does not subscribe to mutation$ until subscribed', () => {
    let subscribed = false;
    const actionStore = rxMutationStore(() =>
      defer(() => {
        subscribed = true;
        return of('created');
      }),
    );

    actionStore.getMutation();

    expect(subscribed).toBe(false);
  });
});
