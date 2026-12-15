import type {
  IncrementalAppendScanOptions,
} from '../../../scan/changes/incremental.js';
import type { ContentFile } from '../../../manifests/index.js';
import type { Predicate } from '../../../predicate/index.js';
import type { RestLoadOptions, StorageCredential } from '../types.js';
import type {
  ArrowStringEncoding,
  ScanBatchOptions,
  ScanFilter,
  ScanOptions,
} from '../../../scan/planning/options.js';
import type { Row } from '../../../rows/index.js';
import type { ScanSourceTask } from '../../../scan/planning/index.js';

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

export interface RestScanOptions<TRow extends object = Row>
  extends
    Omit<ScanOptions<TRow>, 'estimateRows' | 'filter'>,
    RestPlanningOptions {
  filter?: ScanFilter<TRow>;
}

export type RestCountRowsOptions<TRow extends object = Row> = Omit<
  RestScanOptions<TRow>, 'columns' | 'limit'
>;

export interface RestBatchScanOptions<TRow extends object = Row>
  extends RestScanOptions<TRow>, ScanBatchOptions {
  arrowStringEncoding?: ArrowStringEncoding;
}

export interface RestIncrementalAppendOptions<TRow extends object = Row>
  extends IncrementalAppendScanOptions<TRow>, RestPlanningOptions {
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
  tasks: ScanSourceTask[];
  storageCredentials: StorageCredential[];
  planId?: string;
}

export interface RestScanTaskGroup {
  snapshotId: bigint;
  tasks: ScanSourceTask[];
  storageCredentials: StorageCredential[];
  planId?: string;
  metadataLocation?: string;
  tableUuid?: string;
}

export interface RestScanTaskGroupPlan {
  snapshotId: bigint | null;
  taskGroups: ScanSourceTask[][];
  storageCredentials: StorageCredential[];
  planId?: string;
  metadataLocation?: string;
  tableUuid?: string;
}

export interface DeferredRestScanPlan extends RestScanPlan {
  deferredTasks?: AsyncIterable<RestFileScanTask, void, unknown>;
  close?: () => Promise<void>;
}
