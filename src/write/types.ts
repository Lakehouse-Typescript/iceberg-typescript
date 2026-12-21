import type { ManifestContent } from '../manifests/wire.js';
import type { WriteFormat } from '../io/files/formats.js';
import type {
  BranchCommitOptions, SnapshotWriteOptions,
} from './control.js';
import type { ExpectedSnapshotOptions } from './expected-snapshot.js';
import type { PartitionWriterOptions } from '../partition/writer.js';
import type { EncryptionWriteOptions } from '../encryption/index.js';
import type { TableOrcEncryptionOptions } from '../orc/table-encryption.js';
import type { LiveFile } from './file-delta/types.js';
import type { Predicate, WriteDefaultFunctionResolver }
  from '../predicate/index.js';
import type { StatsFunctionResolver } from '../derived-file-metrics/index.js';
import type {
  ContentFileDescriptor,
  HistoricalPartitionLayout,
  ManifestFile,
  LoadedManifest,
} from '../manifests/index.js';
import type { LongLike, PartitionSpec, Schema, SchemaInput }
  from '../metadata/index.js';

interface AppendFileLayout {
  format?: WriteFormat;
  maxRowsPerFile?: number;
  /** Override the table's target size for files written by this operation. */
  targetFileSizeBytes?: LongLike;
  partitionWriter?: PartitionWriterOptions;
  /**
   * Verify the table sort order in each output file instead of sorting buffered
   * rows.
   */
  sortedInput?: boolean;
}

interface AppendEncryption {
  encryption?: EncryptionWriteOptions;
  /**
   * Native ORC columns use caller-generated local keys, independently of
   * Iceberg file encryption.
   */
  orcEncryption?: TableOrcEncryptionOptions;
}

interface AppendPublication {
  /** Publish an append snapshot even when the input contains no rows. */
  commitEmpty?: boolean;
  stageOnly?: boolean;
  wapId?: string;
}

interface AppendEvaluation {
  /**
   * Bind custom v4 write-default functions. An evaluator runs for each row
   * needing the value.
   */
  writeDefaultFunctions?: WriteDefaultFunctionResolver;
  /**
   * Bind custom statistics functions referenced in the table's derived fields.
   */
  statsFunctions?: StatsFunctionResolver;
}

export interface AppendOptions extends SnapshotWriteOptions,
  BranchCommitOptions, AppendFileLayout, AppendEncryption, AppendPublication,
  AppendEvaluation, ExpectedSnapshotOptions {
  /** Require these field IDs, names, types and nullability at publication. */
  expectedSchema?: SchemaInput;
}

export type { WriteFormat } from '../io/files/formats.js';

export interface ReplacePartitionsOptions extends AppendOptions {
  conflict?: 'fail' | 'replace-latest';
  /** Replace rows matching this filter, including when the input is empty. */
  overwriteByRowFilter?: Predicate | true | undefined;
}

export interface PreparedAppend {
  files: ContentFileDescriptor[];
  spec: PartitionSpec;
  schema: Schema;
  waitForFinalWrite?: () => Promise<void>;
}

export interface ContentGroup {
  content: ManifestContent;
  files: ContentFileDescriptor[];
  spec: PartitionSpec;
  dataSequenceNumber?: bigint;
  historicalLayout?: HistoricalPartitionLayout;
}
export interface SnapshotFileChanges {
  groups: ContentGroup[];
  removed: ContentFileDescriptor[];
  summary: Record<string, string>;
  packRewrittenManifests?: true;
  columnUpdates?: ReadonlyMap<string, ContentFileDescriptor>;
}

export interface StagedChangeFiles {
  stagedFile?: { path: string; bytes: Uint8Array };
  waitForFinalWrite?: () => Promise<void>;
}

export interface RowChangeValidation {
  preservesUnchangedRows?: true;
  removesRowsOnly?: true;
  verifyRewriteRows?: 'changed-files' | 'all-files';
  validateReplacedRows?: true;
  validateNewlyVisibleRows?: true;
}

export interface ConflictScope {
  filter?: Predicate | true;
  caseSensitive?: boolean;
  targets?: ReadonlySet<string>;
  rewriteTargets?: readonly LiveFile[];
  rewriteDataSequenceNumber?: bigint;
  fixedHead?: true;
}

export interface PreparedChange
  extends SnapshotFileChanges, StagedChangeFiles, RowChangeValidation {
  created: string[];
  prior?: ManifestFile[];
  loaded?: ReadonlyMap<string, LoadedManifest>;
  conflictScope?: ConflictScope;
}

export type Rows =
  | Iterable<object, unknown, unknown>
  | AsyncIterable<object, unknown, unknown>;
