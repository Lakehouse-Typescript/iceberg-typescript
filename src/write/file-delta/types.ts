import type { AppendFilesOptions, DataFileDescriptor }
  from '../append/index.js';
import type { LongLike } from '../../metadata/index.js';
import type { DeleteOptions } from '../delete/index.js';
import type { FileDescriptor } from '../data-files/descriptor.js';
import type { DataFormat } from '../../io/files/formats.js';
import type { Predicate } from '../../predicate/index.js';
import type { ContentFileDescriptor, FileContent, HistoricalPartitionLayout }
  from '../../manifests/index.js';

interface DeleteDescriptorBase extends FileDescriptor {
  dataSequenceNumber?: LongLike;
}

export interface PositionDeleteFileDescriptor extends DeleteDescriptorBase {
  content: FileContent.PositionDeletes;
  format: DataFormat;
  referencedDataFile?: string | null;
  equalityIds?: null;
  contentOffset?: never;
  contentSize?: never;
}

export interface EqualityDeleteFileDescriptor extends DeleteDescriptorBase {
  content: FileContent.EqualityDeletes;
  format: DataFormat;
  equalityIds: [number, ...number[]];
  referencedDataFile?: null;
  contentOffset?: never;
  contentSize?: never;
}

export interface DeletionVectorFileDescriptor extends DeleteDescriptorBase {
  content: FileContent.PositionDeletes;
  format: 'PUFFIN';
  referencedDataFile: string;
  contentOffset: LongLike;
  contentSize: LongLike;
  equalityIds?: null;
}

export type DeleteFileDescriptor =
  | PositionDeleteFileDescriptor
  | EqualityDeleteFileDescriptor
  | DeletionVectorFileDescriptor;

export type DeleteFileReference =
  string | { path: string; contentOffset: LongLike };

export interface FileDelta {
  addDataFiles?: readonly DataFileDescriptor[];
  addDeleteFiles?: readonly DeleteFileDescriptor[];
  removeDataFiles?: readonly string[];
  removeDeleteFiles?: readonly DeleteFileReference[];
}

export interface RowDeltaOptions extends DeleteOptions, Pick<
  AppendFilesOptions,
  'fileConcurrency' | 'trustFileMetadata' | 'allowMissingWriteDefaults'
> {
  retries?: number;
  expectedSnapshotId?: LongLike | null;
  validateFromSnapshot?: LongLike;
  validateDataFilesExist?: readonly string[];
  validateDeletedFiles?: boolean;
  validateNoConflictingDataFiles?: boolean;
  validateNoConflictingDeleteFiles?: boolean;
  conflictDetectionFilter?: Predicate;
  caseSensitive?: boolean;
}

export interface RewriteFilesOptions extends RowDeltaOptions {
  /** Data sequence number assigned to replacement data files. */
  dataSequenceNumber?: LongLike;
  /** Trust a writer to preserve visible rows in a v2 or later file rewrite. */
  trustRewrittenRows?: boolean;
}

export interface LiveFile {
  file: ContentFileDescriptor;
  specId: number;
  sequence: bigint;
  snapshotId?: bigint | null;
  snapshotTimestamp?: bigint | null;
  historicalLayout?: HistoricalPartitionLayout;
}
