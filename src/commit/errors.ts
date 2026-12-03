import type { OrphanFileCleanupResult }
  from '../maintenance/files/orphans.js';
import { IcebergError } from '../errors.js';
import type { DeepReadonly, TableMetadata } from '../metadata/index.js';

type CommitConflictCode =
  | 'COMMIT_CONFLICT'
  | 'COMMIT_BASE_REPLACED'
  | 'CATALOG_ALREADY_EXISTS'
  | 'CATALOG_NOT_FOUND'
  | 'UNSUPPORTED_FEATURE';

export class CommitConflictError extends IcebergError<CommitConflictCode> {
  constructor(
    message = 'Table metadata changed during the commit',
    code: CommitConflictCode = 'COMMIT_CONFLICT',
  ) {
    super(code, message);
    this.name = 'CommitConflictError';
  }
}

export class MetadataReplacementError extends CommitConflictError {
  override readonly icebergCode = 'COMMIT_BASE_REPLACED';

  constructor() {
    super('Base metadata file was replaced during the commit');
  }
}

export class LocalCommitUnknownError
  extends IcebergError<'COMMIT_STATE_UNKNOWN'>
{
  constructor(
    readonly metadataLocation: string,
    cause: unknown,
  ) {
    super(
      'COMMIT_STATE_UNKNOWN',
      `Could not confirm local metadata publication at ${metadataLocation}`,
      { cause },
    );
    this.name = 'LocalCommitUnknownError';
  }
}

export interface CompactionState {
  readonly metadata: DeepReadonly<TableMetadata>;
}

export class PartialCompactionError<
  Table extends CompactionState = CompactionState,
> extends IcebergError<'PARTIAL_COMPACTION'> {
  constructor(
    readonly table: Table,
    readonly snapshotId: bigint | null,
    readonly committedBatches: number,
    cause: unknown,
  ) {
    super(
      'PARTIAL_COMPACTION',
      `Compaction stopped after ${committedBatches} committed ${
        committedBatches === 1 ? 'batch' : 'batches'}`,
      { cause },
    );
    this.name = 'PartialCompactionError';
  }
}

export class LocalSnapshotCleanupError extends AggregateError {
  readonly icebergCode = 'SNAPSHOT_CLEANUP_INCOMPLETE';

  constructor(
    readonly metadataLocation: string,
    readonly pendingFiles: string[],
    errors: unknown[],
  ) {
    super(
      errors,
      `Snapshot expiration committed at ${metadataLocation
        }, but file cleanup did not finish`,
    );
    this.name = 'LocalSnapshotCleanupError';
  }
}

export class OrphanFileCleanupError
  extends IcebergError<'ORPHAN_CLEANUP_INCOMPLETE'>
{
  constructor(
    readonly result: OrphanFileCleanupResult,
    cause: unknown,
  ) {
    super(
      'ORPHAN_CLEANUP_INCOMPLETE',
      'Orphan file cleanup stopped before processing all candidates',
      { cause },
    );
    this.name = 'OrphanFileCleanupError';
  }
}
