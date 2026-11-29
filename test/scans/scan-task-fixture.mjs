import assert from 'node:assert/strict';
export function fileTask(task) {
  const result = { ...task };
  delete result.scanContext;
  return result;
}

export function waitForAbort(signal, entered) {
  assert.ok(signal);
  signal.throwIfAborted();
  return new Promise((_, reject) => {
    signal.addEventListener('abort', () => reject(signal.reason), {
      once: true,
    });
    entered.resolve();
  });
}
