import { describe, expect, it, vi } from 'vitest';
import { keyedMemo } from './keyed-memo';

describe('keyedMemo', () => {
  it('returns the same value for the same arguments', () => {
    const factory = vi.fn((folderId: string, page: number) => ({ folderId, page }));
    const memo = keyedMemo(factory);

    expect(memo('a', 1)).toBe(memo('a', 1));
    expect(factory).toHaveBeenCalledTimes(1);
  });

  it('creates a value for each different set of arguments', () => {
    const memo = keyedMemo((first: string, second: string) => ({ first, second }));

    expect(memo('a', 'b')).toStrictEqual({ first: 'a', second: 'b' });
    expect(memo('a', 'c')).toStrictEqual({ first: 'a', second: 'c' });
    expect(memo('ab', '')).not.toBe(memo('a', 'b'));
  });
});
