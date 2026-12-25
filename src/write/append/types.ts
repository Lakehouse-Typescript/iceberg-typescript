import type { FileLocations } from '../../io/files/file-io.js';
import type { DataFormat } from '../../io/files/formats.js';
import type {
  ContentFileDescriptor,
  FileContent,
  HistoricalPartitionLayout,
  ManifestFile,
} from '../../manifests/index.js';
import type { Primitive } from '../../metadata/index.js';
import type { AppendOptions } from '../index.js';
import type { FileDescriptor } from '../data-files/descriptor.js';
import type { OrcKeyOptions } from '../../orc/read/encryption.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';
import type {
  V4Manifest, V4TrackedDataFile,
} from '../../manifests/v4/types.js';

export type { DataFormat } from '../../io/files/formats.js';

export interface DataFileDescriptor extends FileDescriptor, Pick<
  ContentFileDescriptor,
  'columnFiles' | 'deletionVector'
> {
  content?: FileContent.Data;
  format: DataFormat;
}

export type DataFiles =
  | Iterable<DataFileDescriptor, unknown, unknown>
  | AsyncIterable<DataFileDescriptor, unknown, unknown>;
export type AppendFilesOptions = Omit<
  AppendOptions,
  'format' | 'maxRowsPerFile' | 'partitionWriter' | 'sortedInput'
> & {
  orc?: OrcKeyOptions;
  /** Maximum data files checked concurrently during import. Defaults to 8. */
  fileConcurrency?: number;
  /** Use supplied v2+ partitions, sort order, and statistics. */
  trustFileMetadata?: boolean;
  /** Use initial defaults for missing fields in historical v3 or v4 files. */
  allowMissingWriteDefaults?: boolean;
};
export type ManifestPaths = FileLocations;
export interface PrewrittenNativeManifest extends Omit<V4Manifest, 'files'> {
  entries: { file: V4TrackedDataFile; specId: number }[];
}
export interface PrewrittenManifest {
  manifest: ManifestFile;
  minimumDataSequence?: bigint;
  files: ContentFileDescriptor[];
  fileAliases: [raw: string, resolved: string][];
  copy?: { bytes: Buffer };
  rewrite?: HistoricalPartitionLayout;
  legacyLayout?: HistoricalPartitionLayout;
  dataSequences?: (bigint | null)[];
  native?: PrewrittenNativeManifest;
}
export type ResolvedDataFile =
  (DataFileDescriptor | ContentFileDescriptor) & { specId: number };

export interface ManifestAppendLayouts {
  files: ReadonlyMap<ResolvedDataFile, ReadonlyMap<string, Primitive>>;
  retired: Map<number, Primitive>;
}

export interface DescribeDataFileOptions {
  format?: DataFormat;
  specId?: number;
  schemaId?: number;
  keyMetadata?: Uint8Array;
  encryption?: EncryptionOptions;
  orc?: OrcKeyOptions;
  metrics?: boolean;
  transformResolver?: TransformResolver;
}
