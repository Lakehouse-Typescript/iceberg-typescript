/** Loads scan readers and planners before a latency-sensitive scan. */
export interface ScanPreparationOptions {
  includeDeleteReaders?: boolean;
}

export async function prepareScan(
  options: ScanPreparationOptions = {},
): Promise<void> {
  await Promise.all([
    import('./column-output.js'),
    import('./planning.js'),
    import('./planning/manifest-pruning.js'),
    import('./task-read-planner.js'),
    import('../parquet/read/plaintext.js'),
    import('../parquet/read/scan/captured-flat.js'),
    import('../predicate/planning-binder.js'),
    ...(options.includeDeleteReaders
      ? [import('./task-delete-loader.js')]
      : []),
  ]);
}

/**
 * Loads scan readers, planners, and Arrow output before a latency-sensitive
 * scan.
 */
export async function prepareArrowScan(
  options: ScanPreparationOptions = {},
): Promise<void> {
  await Promise.all([
    prepareScan(options),
    import('../arrow/output.js'),
  ]);
}
