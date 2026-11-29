export function setTimeout<Value>(
  delay: number,
  value?: Value,
  options?: { signal?: AbortSignal },
): Promise<Value | undefined> {
  const signal = options?.signal;
  return new Promise((resolve, reject) => {
    signal?.throwIfAborted();
    const timer = globalThis.setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve(value);
    }, delay);
    function abort(): void {
      globalThis.clearTimeout(timer);
      reject(signal?.reason);
    }
    signal?.addEventListener('abort', abort, { once: true });
  });
}
