import type { DeepReadonly, TableMetadata } from '../metadata/index.js';
export {
  CommitConflictError,
  MetadataReplacementError,
  LocalCommitUnknownError,
  PartialCompactionError,
  OrphanFileCleanupError,
} from '../error-definitions.js';

export interface CompactionState {
  readonly metadata: DeepReadonly<TableMetadata>;
}

export { LocalSnapshotCleanupError } from '../error-definitions.js';
