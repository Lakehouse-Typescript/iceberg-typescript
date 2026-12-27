import type { ContentFileDescriptor } from '../../manifests/index.js';
import type {
  Predicate,
  WriteDefaultFunctionResolver,
} from '../../predicate/index.js';
import type { LongLike, SnapshotSelection } from '../../metadata/index.js';
import type { ColumnReference } from '../../metadata/schema/fields.js';
import type { ScanMetricsReporter } from '../metadata/metrics.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import type { ReadLimits } from '../../io/read/limits.js';

export interface PlannedFile<
  File extends ContentFileDescriptor = ContentFileDescriptor,
> {
  file: File;
  specId: number;
  snapshotId: bigint | null;
  dataSequenceNumber: bigint;
  /** Null when the originating file sequence is absent in legacy metadata. */
  fileSequenceNumber: bigint | null;
  snapshotTimestamp?: bigint | null;
}
export interface FileScanRange {
  start: bigint;
  length: bigint;
}
export interface ScanTaskContext {
  readonly tableUuid?: string;
  readonly tableLocation: string;
  readonly metadataUpdatedAt: LongLike;
  readonly currentSchemaId?: number;
  readonly lastSequenceNumber?: bigint;
  readonly schemaId: number;
  readonly snapshotId: bigint | null;
  readonly where?: Predicate;
  /** Evaluate the full filter with the row's metadata columns. */
  readonly metadataFilter?: true;
  readonly caseSensitive: boolean;
}

export interface FileScanTask extends PlannedFile {
  scanContext?: ScanTaskContext;
  deletes: PlannedFile[];
  range?: FileScanRange;
  /**
   * Portion of the scan predicate still to apply after partition evaluation.
   */
  residual?: Predicate;
}

export interface ScanSourceTask {
  file: ContentFileDescriptor;
  specId: number;
  snapshotId?: bigint | null;
  deletes: readonly { file: ContentFileDescriptor }[];
  dataSequenceNumber?: bigint;
  snapshotTimestamp?: bigint | null;
  residual?: Predicate;
  range?: FileScanRange;
}

export interface ManifestPlanCounts {
  dataManifests: number;
  deleteManifests: number;
  scannedDataManifests: number;
  scannedDeleteManifests: number;
  skippedDataFiles: number;
  skippedDataFilesInManifests?: number;
  unknownPrunedDataFiles?: true;
}

export type ScanFunctionResolver = WriteDefaultFunctionResolver;

export interface PlanOptions extends SnapshotSelection {
  /** Use the schema stored on the selected snapshot when planning. */
  useSnapshotSchema?: boolean;
  /** Verify v3 row ID allocations or native v4 leaf counts before pruning. */
  verifyManifests?: boolean;
  where?: Predicate | undefined;
  /** Omit file residuals while still using the predicate to prune files. */
  ignoreResiduals?: boolean;
  /**
   * Limit returned column metrics to these fields. By default all stored
   * metrics are returned.
   */
  statsFields?: readonly ColumnReference[];
  /**
   * Resolves named scan columns case-insensitively when false. Defaults to
   * true.
   */
  caseSensitive?: boolean;
  /**
   * Resolves trusted Iceberg function references in scan expressions and server
   * residuals.
   */
  functions?: ScanFunctionResolver;
  metricsReporter?: ScanMetricsReporter;
  /**
   * Request advisory estimates in metricsReporter for direct equality and IN
   * predicates.
   */
  estimateRows?: boolean;
  encryption?: EncryptionOptions | undefined;
  readLimits?: ReadLimits | undefined;
}
