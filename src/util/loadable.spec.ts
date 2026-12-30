import { BehaviorSubject, of, Subject } from 'rxjs';
import { describe, expect, it, vi } from 'vitest';
import { combineLoadables, combineLoadables$, Loadable, mapLoadableData } from './loadable';

describe('mapLoadableData', () => {
  it('does not map the same data twice in a row', () => {
    const mapper = vi.fn((data: number[]) => data.length);
    const source$ = new Subject<Loadable<number[]>>();
    const values: Array<Loadable<number>> = [];
    source$.pipe(mapLoadableData(mapper)).subscribe((value) => values.push(value));

    const data = [1, 2];
    source$.next({ loading: false, data });
    source$.next({ loading: true, data });

    expect(mapper).toHaveBeenCalledTimes(1);
    expect(values.map((v) => v.data)).toStrictEqual([2, 2]);
  });

  it('maps new data again', () => {
    const mapper = vi.fn((data: number[]) => data.length);
    const source$ = new Subject<Loadable<number[]>>();
    source$.pipe(mapLoadableData(mapper)).subscribe();

    const first = [1];
    source$.next({ loading: false, data: first });
    source$.next({ loading: false, data: [1, 2] });
    source$.next({ loading: false, data: first });

    expect(mapper).toHaveBeenCalledTimes(3);
  });
});

describe('combineLoadables', () => {
  it('leaves data undefined until every input has data', () => {
    const combined = combineLoadables({
      a: { loading: true } as Loadable<string>,
      b: { loading: false, data: 1 } as Loadable<number>,
    });

    expect(combined.loading).toBe(true);
    expect(combined.data).toBeUndefined();
  });

  it('combines data when every input has data', () => {
    const combined = combineLoadables({
      a: { loading: false, data: 'x' } as Loadable<string>,
      b: { loading: false, data: 1 } as Loadable<number>,
    });

    expect(combined).toStrictEqual({ loading: false, data: { a: 'x', b: 1 }, error: undefined });
  });
});

describe('combineLoadables$', () => {
  it('emits an empty loaded state for an empty record', () => {
    const values: Array<Loadable<object>> = [];
    combineLoadables$({}).subscribe((value) => values.push(value));

    expect(values).toStrictEqual([{ loading: false, data: {}, error: undefined }]);
  });

  it('clears the error when a Loadable source recovers', () => {
    const source$ = new BehaviorSubject<Loadable<string>>({ loading: false, error: 'boom' });
    const values: Array<Loadable<{ a: string }>> = [];
    combineLoadables$({ a: source$ }).subscribe((value) => values.push(value));

    source$.next({ loading: false, data: 'recovered' });

    expect(values.at(-1)).toStrictEqual({ loading: false, data: { a: 'recovered' }, error: undefined });
  });

  it('wraps plain observables', () => {
    const values: Array<Loadable<{ a: string; b: number }>> = [];
    combineLoadables$({ a: of('x'), b: of(1) }).subscribe((value) => values.push(value));

    expect(values.at(-1)).toStrictEqual({ loading: false, data: { a: 'x', b: 1 }, error: undefined });
  });
});
