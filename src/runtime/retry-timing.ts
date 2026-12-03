export const maxTimerDelay = 2_147_483_647;

export function jitteredBackoff(
  attempt: number,
  minWait: number,
  maxWait: number,
): number {
  const base = Math.min(
    minWait * 2 ** Math.min(attempt, 31), maxWait, maxTimerDelay,
  );
  if (base <= 0) {
    return base;
  }
  const jitter = Math.floor(Math.random() * Math.max(1, Math.floor(base / 10)));
  return Math.min(base + jitter, maxWait, maxTimerDelay);
}

export function jitteredCommitBackoff(
  attempt: number,
  minWait: number,
  maxWait: number,
): number {
  const base = Math.min(
    minWait * 2 ** Math.min(attempt + 1, 31), maxWait, maxTimerDelay,
  );
  if (base <= 0) {
    return base;
  }
  const minimum = Math.max(Math.min(minWait, base), Math.ceil(base / 2));
  const jitter = Math.floor(Math.random() * (base - minimum + 1));
  return Math.min(minimum + jitter, maxWait, maxTimerDelay);
}

const transientStatuses = new Set([408, 429, 500, 502, 503, 504]);

export function isTransientHttpStatus(status: number): boolean {
  return transientStatuses.has(status);
}
