import { v4VectorDataLocations } from '../../manifests/v4/types.js';
import type { ContentFileDescriptor, DataFile } from '../../manifests/model.js';

function copyBytes(bytes: Uint8Array): Uint8Array {
  return Buffer.isBuffer(bytes) ? Buffer.from(bytes) : Uint8Array.from(bytes);
}

function copyBounds(
  bounds: ReadonlyMap<number, Uint8Array>,
): Map<number, Uint8Array> {
  const copy = new Map<number, Uint8Array>();
  for (const [id, bytes] of bounds) {
    copy.set(id, copyBytes(bytes));
  }
  return copy;
}

function copyPartition(partition: ContentFileDescriptor['partition']) {
  partition = { ...partition };
  for (const name of Object.keys(partition)) {
    const value = partition[name];
    if (value instanceof Uint8Array) {
      partition[name] = copyBytes(value);
    }
  }
  return partition;
}

export function copyAvroDataFileWithoutMetrics(file: DataFile): DataFile {
  return {
    content: file.content,
    path: file.path,
    format: file.format,
    partition: copyPartition(file.partition),
    recordCount: file.recordCount,
    fileSize: file.fileSize,
    sortOrderId: file.sortOrderId ?? null,
    firstRowId: file.firstRowId ?? null,
    equalityIds: file.equalityIds?.slice() ?? null,
    referencedDataFile: file.referencedDataFile ?? null,
    contentOffset: file.contentOffset ?? null,
    contentSize: file.contentSize ?? null,
    keyMetadata: file.keyMetadata ? copyBytes(file.keyMetadata) : null,
    splitOffsets: file.splitOffsets?.slice() ?? null,
  };
}

export function copyManifestDataFile<File extends ContentFileDescriptor>(
  file: File,
): File {
  const copied = { ...file, partition: copyPartition(file.partition) };
  if (file.equalityIds) {
    copied.equalityIds = [...file.equalityIds];
  }
  if (file.splitOffsets) {
    copied.splitOffsets = [...file.splitOffsets];
  }
  if (file.keyMetadata) {
    copied.keyMetadata = copyBytes(file.keyMetadata);
  }
  if (file.columnSizes) {
    copied.columnSizes = new Map(file.columnSizes);
  }
  if (file.valueCounts) {
    copied.valueCounts = new Map(file.valueCounts);
  }
  if (file.nullCounts) {
    copied.nullCounts = new Map(file.nullCounts);
  }
  if (file.nanCounts) {
    copied.nanCounts = new Map(file.nanCounts);
  }
  if (file.lowerBounds) {
    copied.lowerBounds = copyBounds(file.lowerBounds);
  }
  if (file.upperBounds) {
    copied.upperBounds = copyBounds(file.upperBounds);
  }
  const reference = v4VectorDataLocations.get(file);
  if (reference !== undefined) {
    v4VectorDataLocations.set(copied, reference);
  }
  return copied;
}
