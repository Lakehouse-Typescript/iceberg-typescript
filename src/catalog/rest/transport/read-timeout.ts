import { IcebergError } from '../../../errors.js';
import { maxTimerDelay } from '../../../runtime/retry-timing.js';

export function restReadTimeout(timeoutMs: number) {
  if (
    !Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0xffffffff
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid REST request timeout');
  }
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = performance.now() + timeoutMs;
  function clear(): void {
    clearTimeout(timer);
  }
  function schedule(until: number): void {
    const remaining = until - performance.now();
    if (remaining <= 0) {
      controller.abort(new IcebergError('TIMEOUT', 'REST read timed out'));
      return;
    }
    timer = setTimeout(
      () => schedule(until), Math.min(remaining, maxTimerDelay),
    );
    timer.unref?.();
  }
  schedule(deadline);
  return {
    deadline,
    signal: controller.signal,
    progress() {
      clear();
      schedule(performance.now() + timeoutMs);
    },
    clear,
  };
}
