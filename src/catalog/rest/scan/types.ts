import type {
  IncrementalAppendScanOptions,
} from '../../../scan/incremental.js';
import type { ContentFile } from '../../../manifests/index.js';
import type { Predicate } from '../../../predicate/index.js';
import type { RestLoadOptions, StorageCredential } from '../types.js';
import type { ScanBatchOptions, ScanOptions } from '../../../scan/options.js';

export interface RestPlanningOptions extends RestLoadOptions {
  planning?: 'client' | 'server';
  planningTimeoutMs?: number;
  predicateEncoding?: 'legacy' | 'current';
  /**
   * Full Iceberg field names for which to request server-planned column
   * statistics.
   */
  statsFields?: readonly string[];
}

export interface RestScanOptions
  extends
    Omit<ScanOptions, 'estimateRows'>,
    RestPlanningOptions {}

export type RestCountRowsOptions = Omit<RestScanOptions, 'columns' | 'limit'>;

export interface RestBatchScanOptions
  extends RestScanOptions, ScanBatchOptions {}

export interface RestIncrementalAppendOptions
  extends IncrementalAppendScanOptions, RestPlanningOptions {
  serverStart?: 'exclusive' | 'inclusive';
}

export interface RestAppendRange {
  'start-snapshot-id': bigint;
  'end-snapshot-id': bigint;
}

export interface RestScanFile {
  file: ContentFile;
  specId: number;
  dataSequenceNumber?: bigint;
  /** Average uncompressed value size in bytes, keyed by field ID. */
  averageValueSizes?: ReadonlyMap<number, number>;
}

export interface RestFileScanTask extends RestScanFile {
  deletes: RestScanFile[];
  residual?: Predicate;
}

export interface RestScanPlan {
  snapshotId: bigint | null;
  tasks: RestFileScanTask[];
  storageCredentials: StorageCredential[];
  planId?: string;
}
