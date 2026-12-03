import type { Row } from '../../rows/index.js';
import type { EncryptionWriteOptions } from '../../encryption/index.js';
import type { ColumnReference } from '../../metadata/schema/fields.js';
import type { LongLike } from '../../metadata/index.js';
import type { TableOrcEncryptionOptions } from '../../orc/table-encryption.js';
import type { PositionsByFile } from '../../deletes/positions.js';
import type {
  BranchCommitOptions, SnapshotWriteOptions,
} from '../control.js';
import type { WriteFormat } from '../index.js';

export interface DeleteOptions
  extends SnapshotWriteOptions, BranchCommitOptions {
  encryption?: EncryptionWriteOptions;
}
export interface RowDeleteOptions extends DeleteOptions {
  format?: WriteFormat;
  orcEncryption?: TableOrcEncryptionOptions;
}
export interface PredicateDeleteOptions extends RowDeleteOptions {
  /** Re-evaluate the predicate on the latest snapshot with 'delete-latest'. */
  conflict?: 'fail' | 'delete-latest';
}
export interface PositionDeleteOptions extends RowDeleteOptions {
  payloadColumns?: readonly ColumnReference[];
}
export interface PositionDelete {
  path: string;
  position: LongLike;
  row?: Row;
}

export type Positions = PositionsByFile;
