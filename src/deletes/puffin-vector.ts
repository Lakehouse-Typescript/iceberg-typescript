import { openEncryptedRange, readEncrypted } from '../encryption/index.js';
import { IcebergError } from '../errors.js';
import { openRangeFile, type BufferRangeFile, type FileIO }
  from '../io/files/file-io.js';
import type { ContentFileDescriptor } from '../manifests/model.js';
import { resolveMetadataPath } from '../metadata/location.js';
import { openPuffin } from '../puffin/index.js';
import type { PuffinFile, PuffinReadOptions } from '../puffin/index.js';

type VectorFile = Pick<ContentFileDescriptor,
  'path' | 'fileSize' | 'keyMetadata'>;
type VectorBlob = Pick<ContentFileDescriptor,
  'path' | 'contentOffset' | 'contentSize' | 'recordCount'>;

const blobIndexes = new WeakMap<PuffinFile, Map<string, number>>();

function vectorBlobIndex(puffin: PuffinFile, file: VectorBlob): number {
  const { contentOffset, contentSize } = file;
  if (contentOffset == null || contentSize == null) {
    return -1;
  }
  if (puffin.blobs.length < 16) {
    return puffin.blobs.findIndex((blob) =>
      blob.offset === contentOffset && blob.length === contentSize);
  }
  let indexes = blobIndexes.get(puffin);
  if (!indexes) {
    indexes = new Map(puffin.blobs.map((blob, index) =>
      [`${blob.offset}:${blob.length}`, index]));
    blobIndexes.set(puffin, indexes);
  }
  return indexes.get(`${contentOffset}:${contentSize}`) ?? -1;
}

export async function openVectorPuffin(
  io: FileIO,
  { path, fileSize, keyMetadata }: VectorFile,
  options?: PuffinReadOptions,
): Promise<PuffinFile> {
  const size = fileSize === 0n ? await io.size?.(path) : fileSize;
  let range: BufferRangeFile | undefined;
  if (size !== undefined) {
    range = keyMetadata == null
      ? await openRangeFile(io, path, size)
      : await openEncryptedRange(io, path, keyMetadata, size);
  }
  const source = range ?? (keyMetadata == null
    ? await io.read(path)
    : await readEncrypted(io, path, keyMetadata, size));
  return openPuffin(source, options);
}

export function puffinVectorBlob(
  puffin: PuffinFile,
  file: VectorBlob,
) {
  const { path, recordCount } = file;
  const index = vectorBlobIndex(puffin, file);
  const blob = puffin.blobs[index];
  const reference = blob?.properties?.['referenced-data-file'];
  if (
    blob?.type !== 'deletion-vector-v1' || !reference ||
    blob.properties?.cardinality !== String(recordCount)
  ) {
    throw new IcebergError(
      'CORRUPT_DATA', `Invalid deletion vector footer for ${path}`,
    );
  }
  return { index, blob, reference };
}

export async function readImportedVector(
  io: FileIO,
  file: ContentFileDescriptor,
  target: string,
  options?: PuffinReadOptions & { relativeTo?: string | undefined },
) {
  const puffin = await openVectorPuffin(io, file, options);
  const { index, reference } = puffinVectorBlob(puffin, file);
  const relativeTo = options?.relativeTo;
  const location = relativeTo === undefined
    ? reference
    : resolveMetadataPath(relativeTo, reference);
  if (location !== target) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Deletion vector references a different data file: ${file.path}`,
    );
  }
  const vector = await puffin.readDeletionVector(index);
  return { reference, vector };
}
