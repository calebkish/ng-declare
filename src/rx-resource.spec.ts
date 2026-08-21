import { defer, of, throwError } from 'rxjs';
import { rxMutationStore } from './rx-mutation';

describe('rxMutationStore', () => {
  it('emits action results from the raw action stream', () => {
    const actionStore = rxMutationStore(() => of('created'));
    const action = actionStore.getMutation();

    const values: string[] = [];

    action.$.subscribe((value) => values.push(value));

    expect(values).toEqual(['created']);
  });

  it('emits action success events when the action succeeds', () => {
    const actionStore = rxMutationStore(() => of('created'));
    const successValues: Array<{ data: string }> = [];

    actionStore.success$.subscribe((value: { data: string }) => successValues.push(value));

    const action = actionStore.getMutation();

    action.$.subscribe();

    expect(successValues).toEqual([{ data: 'created' }]);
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

    expect(values).toEqual([
      {
        loading: true,
        data: undefined,
        error: undefined,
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
    const successValues: Array<{ data: string }> = [];

    actionStore.success$.subscribe((value: { data: string }) => successValues.push(value));

    action.$.subscribe((value: string) => rawValues.push(value));

    action.loadable$.subscribe((loadable: { data?: string }) => {
      if (loadable.data) {
        loadableValues.push(loadable.data);
      }
    });

    expect(actionSubscribeCount).toBe(1);
    expect(rawValues).toEqual(['created']);
    expect(loadableValues).toEqual(['created']);
    expect(successValues).toEqual([{ data: 'created' }]);
  });

  it('does not emit action success when the action fails', () => {
    const actionStore = rxMutationStore(() => throwError(() => new Error('boom')));
    const successValues: Array<{ data: string }> = [];
    const errors: Error[] = [];

    actionStore.success$.subscribe((value: { data: string }) => successValues.push(value));

    const action = actionStore.getMutation();

    action.$.subscribe({
      error: (error: Error) => errors.push(error),
    });

    expect(successValues).toEqual([]);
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
