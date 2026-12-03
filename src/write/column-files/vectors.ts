import { requiredValue } from '../../required-value.js';
import { randomUUID } from 'node:crypto';
import { writeDeletionVectorPuffin }
  from '../../deletes/write-vector-puffin.js';
import { sealFile, type EncryptionWriter } from '../../encryption/index.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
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
    const vector = requiredValue(
      vectors[index],
      "writeColumnDeleteVectors vectors element",
    );
    const file = requiredValue(
      columnUpdates.get(vector.path),
      "writeColumnDeleteVectors lookup result",
    );
    file.deletionVector = {
      location: path,
      offset,
      sizeInBytes: length,
      cardinality,
      ...(encoded.keyMetadata && { keyMetadata: encoded.keyMetadata }),
    };
  }
}
