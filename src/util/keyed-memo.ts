const KEY_SEPARATOR = '\u0000';

/**
 * Memoizes `factory` by string key, returning the same value for repeated calls
 * with the same key. Assumes the factory never returns `undefined`.
 */
export function keyedMemo<Args extends (string | number | boolean)[], T>(
  factory: (...args: Args) => T,
): (...args: Args) => T {
  const cache = new Map<string, T>();
  return (...args: Args) => {
    const key = args.join(KEY_SEPARATOR);
    let value = cache.get(key);
    if (value === undefined) {
      value = factory(...args);
      cache.set(key, value);
    }
    return value;
  };
}


