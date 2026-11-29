import type {
  ContentFile, ContentFileDescriptor, DataFile, FileContent, ManifestContent,
  ManifestFile, PositionDeleteFile, readManifest,
} from 'iceberg-typescript/manifests';
import type { parseMetadata } from 'iceberg-typescript/metadata';
import type {
  DataFileDescriptor, DeleteFileDescriptor,
} from 'iceberg-typescript/table';
import type { TrackedContent } from '../../dist/manifests/wire.js';
import type {
  V4ManifestInfo, V4TrackedFile,
} from '../../dist/manifests/v4/types.js';

type ExpectFalse<T extends false> = T;
type ExpectTrue<T extends true> = T;
type Assignable<From, To> = From extends To ? true : false;

export type ManifestRejectsFileContent = ExpectFalse<
  Assignable<FileContent.PositionDeletes, ManifestFile['content']>
>;

export type ManifestUsesPublicEnum = ExpectTrue<
  Assignable<ManifestContent.Deletes, ManifestFile['content']>
>;

type FileInput = Pick<
  ContentFileDescriptor, 'path' | 'partition' | 'fileSize' | 'recordCount'
>;

export type EqualityDeleteRequiresIds = ExpectFalse<
  Assignable<
    FileInput & { content: FileContent.EqualityDeletes; format: 'PARQUET' },
    ContentFile
  >
>;

export type DataFileRequiresDataContent = ExpectFalse<
  Assignable<PositionDeleteFile['content'], DataFile['content']>
>;

export type ContentFileIncludesPositionDeletes = ExpectTrue<
  Assignable<PositionDeleteFile, ContentFile>
>;

export type PuffinRequiresDeletionContent = ExpectFalse<
  Assignable<
    FileInput & { content: FileContent.Data; format: 'PUFFIN' },
    ContentFile
  >
>;

export type TrackedManifestRequiresInfo = ExpectFalse<
  Assignable<
    Pick<V4TrackedFile, 'location' | 'fileSize' | 'tracking' | 'recordCount'> &
      { fileFormat: 'PARQUET'; contentType: TrackedContent.DataManifest },
    V4TrackedFile
  >
>;

type ReadEntry<Source> = Source extends IterableIterator<
  infer Entry, void, unknown
> ? Entry : never;

export type ReaderReturnsValidatedContent = ExpectTrue<
  Assignable<ReadEntry<ReturnType<typeof readManifest>>['file'],
    ContentFile>
>;

export type NativeLeafRequiresParquet = ExpectFalse<
  Assignable<
    Pick<V4TrackedFile, 'location' | 'fileSize' | 'tracking' | 'recordCount'>
      & {
        fileFormat: 'ORC';
        contentType: TrackedContent.DataManifest;
        manifestInfo: V4ManifestInfo<4>;
      },
    V4TrackedFile
  >
>;

type ParsedV3 = Extract<ReturnType<typeof parseMetadata>, {
  'format-version': 3;
}>;

export type V3ReaderReturnsNextRowId = ExpectTrue<
  Assignable<bigint, ParsedV3['next-row-id']>
>;
export type V3ReaderRequiresNextRowId = ExpectFalse<
  Assignable<undefined, ParsedV3['next-row-id']>
>;

export type AppendRejectsPuffin = ExpectFalse<
  Assignable<FileInput & { format: 'PUFFIN' }, DataFileDescriptor>
>;

export type ImportedEqualityDeleteRequiresIds = ExpectFalse<
  Assignable<
    FileInput & { content: FileContent.EqualityDeletes; format: 'PARQUET' },
    DeleteFileDescriptor
  >
>;

export type ImportedVectorRequiresSize = ExpectFalse<
  Assignable<
    FileInput & {
      content: FileContent.PositionDeletes;
      format: 'PUFFIN';
      referencedDataFile: string;
      contentOffset: number;
    },
    DeleteFileDescriptor
  >
>;
