import type { FormatVersion, Schema } from '../../metadata/index.js';
import type { ColumnScanOptions } from '../planning/options.js';
import type { ScanOutput } from './index.js';

// Browser feature bundles use the same hooks as the standalone table bundle.
export const tableScanOutput = Symbol.for('iceberg-typescript.tableScanOutput');
export const catalogScanOutput =
  Symbol.for('iceberg-typescript.catalogScanOutput');

export type ColumnOutput<T> = (
  schema: Schema,
  options: ColumnScanOptions<object>,
  version: FormatVersion,
) => ScanOutput<T>;

export interface LazyColumnOutput<T> {
  load(): Promise<ColumnOutput<T>>;
}
