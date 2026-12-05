/** Loads scan readers and planners before a latency-sensitive scan. */
export interface ScanPreparationOptions {
  includeDeleteReaders?: boolean;
}

export async function prepareScan(
  options: ScanPreparationOptions = {},
): Promise<void> {
  await Promise.all([
    import('./output/columns.js'),
    import('./planning/index.js'),
    import('./planning/manifest-pruning.js'),
    import('./tasks/read-planner.js'),
    import('../table/local/metadata-cache.js'),
    import('../parquet/read/plaintext.js')
      .then(({ loadBatchReader }) => loadBatchReader()),
    import('../parquet/read/scan/captured-flat.js'),
    import('../predicate/expression/binder.js'),
    ...(options.includeDeleteReaders
      ? [import('./tasks/delete-loader.js')]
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
