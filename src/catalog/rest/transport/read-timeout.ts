import { catalogError } from '../../errors.js';
import { maxTimerDelay } from '../../../runtime/retry-timing.js';

function validateTimeout(timeoutMs: number): void {
  if (
    !Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0xffffffff
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid REST request timeout');
  }
}

export function restRequestTimeout(timeoutMs: number) {
  validateTimeout(timeoutMs);
  const controller = new AbortController();
  const deadline = performance.now() + timeoutMs;
  let timer: ReturnType<typeof setTimeout> | undefined;
  function clear(): void {
    clearTimeout(timer);
  }
  function schedule(): void {
    const remaining = deadline - performance.now();
    if (remaining <= 0) {
      controller.abort(catalogError('TIMEOUT', 'REST request timed out'));
      return;
    }
    timer = setTimeout(schedule, Math.min(remaining, maxTimerDelay));
  }
  schedule();
  return { deadline, signal: controller.signal, clear };
}

export function restReadTimeout(timeoutMs: number) {
  validateTimeout(timeoutMs);
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = performance.now() + timeoutMs;
  function clear(): void {
    clearTimeout(timer);
  }
  function schedule(until: number): void {
    const remaining = until - performance.now();
    if (remaining <= 0) {
      controller.abort(catalogError('TIMEOUT', 'REST read timed out'));
      return;
    }
    timer = setTimeout(
      () => schedule(until), Math.min(remaining, maxTimerDelay),
    );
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
