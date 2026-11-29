export function awaitWithSignal<T>(
  value: T | PromiseLike<T>,
  signal?: AbortSignal,
): Promise<Awaited<T>> {
  const pending = Promise.resolve(value);
  if (!signal) {
    return pending;
  }
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    if (signal.aborted) {
      abort();
    } else {
      signal.addEventListener('abort', abort, { once: true });
    }
    void pending.then(
      (result) => {
        signal.removeEventListener('abort', abort);
        resolve(result);
      },
      (error: unknown) => {
        signal.removeEventListener('abort', abort);
        reject(error);
      },
    );
  });
}
