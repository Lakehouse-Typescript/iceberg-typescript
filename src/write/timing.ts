export type WriteTimingStage =
  | 'data-files'
  | 'manifest-prepare'
  | 'manifest-write'
  | 'commit';

export interface WriteTiming {
  stage: WriteTimingStage;
  durationMs: number;
  outcome: 'success' | 'failure';
}

/** Reports a completed stage. Async results run independently of the write. */
export type WriteTimingReporter = (
  timing: Readonly<WriteTiming>,
) => void | Promise<void>;

export function measureWriteTiming<T>(
  reporter: WriteTimingReporter | undefined,
  stage: WriteTimingStage,
  work: () => Promise<T>,
  completion?: (value: T) => Promise<void> | undefined,
): Promise<T> {
  if (!reporter) {
    return work();
  }
  const start = performance.now();
  const report = (outcome: WriteTiming['outcome']) => {
    try {
      const pending = reporter({
        stage, durationMs: performance.now() - start, outcome,
      });
      if (pending) {
        void Promise.resolve(pending).catch(() => {});
      }
    } catch {
      // An observer must never change the outcome of a write.
    }
  };
  return (async () => {
    try {
      const value = await work();
      const pending = completion?.(value);
      if (pending) {
        // Pipelined writes can finish after the next stage has started.
        void pending.then(() => report('success'), () => report('failure'));
      } else {
        report('success');
      }
      return value;
    } catch (error) {
      report('failure');
      throw error;
    }
  })();
}
