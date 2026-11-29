import { randomUUID } from 'node:crypto';
import { writeDeletionVectorPuffin }
  from '../../deletes/write-vector-puffin.js';
import { sealFile, type EncryptionWriter } from '../../encryption/index.js';
import { IcebergError } from '../../errors.js';
import type { WritableFileIO } from '../../io/file-io.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import { retainedMetadataPath } from '../../metadata/location.js';
import type { TableMetadata } from '../../metadata/index.js';
import { puffinTableWriteLimits } from '../../puffin/index.js';

export type ColumnDeleteVectors = Parameters<
  typeof writeDeletionVectorPuffin
>[0];

export async function writeColumnDeleteVectors(
  io: WritableFileIO,
  table: Pick<TableMetadata, 'location' | 'properties'>,
  location: (name: string) => string,
  vectors: ColumnDeleteVectors,
  columnUpdates: ReadonlyMap<string, ContentFileDescriptor>,
  encryption: EncryptionWriter | undefined,
  created: string[],
  signal?: AbortSignal,
): Promise<void> {
  const { bytes, blobs } = writeDeletionVectorPuffin(
    vectors.map(({ path, positions }) => ({
      path: retainedMetadataPath(table.location, path),
      positions,
    })),
    puffinTableWriteLimits(table.properties),
  );
  const encoded = sealFile(bytes, encryption);
  const path = location(`${randomUUID()}.puffin`);
  await io.write(path, encoded.bytes, signal);
  created.push(path);
  for (const [index, { offset, length, cardinality }] of blobs.entries()) {
    const vector = vectors[index];
    const file = vector && columnUpdates.get(vector.path);
    if (!file) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        'Unexpected column-file deletion vector',
      );
    }
    file.deletionVector = {
      location: path,
      offset,
      sizeInBytes: length,
      cardinality,
      ...(encoded.keyMetadata && { keyMetadata: encoded.keyMetadata }),
    };
  }
}
