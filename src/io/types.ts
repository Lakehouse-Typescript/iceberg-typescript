import type { ListedFile, WritableFileIO } from './files/file-io.js';

export interface LocalReadIdentity {
  readonly path: string;
  readonly fingerprint: string;
}

export interface ObjectStoreFileIO extends WritableFileIO {
  readRange(
    location: string,
    offset: bigint,
    length: number,
    expectedSize?: bigint,
    signal?: AbortSignal,
  ): Promise<Uint8Array>;
  size(location: string, signal?: AbortSignal): Promise<bigint>;
  listFiles(
    directory: string,
    signal?: AbortSignal,
  ): AsyncIterable<ListedFile, unknown, unknown>;
  deleteFileIfUnchanged(
    file: ListedFile,
    signal?: AbortSignal,
  ): Promise<boolean>;
}

export type ObjectStoreReadOperations =
  Pick<
    ObjectStoreFileIO,
    'read' | 'readBounded' | 'readRange' | 'size' | 'getFileVersion'
  >;

export type ObjectStoreListingOperations =
  Pick<ObjectStoreFileIO, 'listFiles' | 'deleteFileIfUnchanged'>;
