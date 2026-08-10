/**
 * Memoizes `factory` by string key, returning the same value for repeated calls
 * with the same key. Assumes the factory never returns `undefined`.
 */
export function keyedMemo<T>(factory: (key: string) => T): (key: string) => T {
  const cache = new Map<string, T>();
  return (key) => {
    let value = cache.get(key);
    if (value === undefined) {
      value = factory(key);
      cache.set(key, value);
    }
    return value;
  };
}
