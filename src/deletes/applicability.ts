import { FileContent } from '../manifests/wire.js';
import type { ContentFileDescriptor } from '../manifests/index.js';
import { partitionKey } from '../values/index.js';

export function deleteAppliesThrough(
  content: FileContent,
  sequence: bigint,
): bigint {
  return content === FileContent.EqualityDeletes ? sequence - 1n : sequence;
}

export function globalEqualityDelete(
  content: FileContent,
  unpartitioned: boolean,
): boolean {
  return content === FileContent.EqualityDeletes && unpartitioned;
}

interface PartitionedFile {
  specId: number;
  file: ContentFileDescriptor;
}

export function deletePartitionMismatch(
  data: PartitionedFile,
  deletion: PartitionedFile,
  dataPartition?: string,
): 'spec' | 'tuple' | undefined {
  if (data.specId !== deletion.specId) {
    return 'spec';
  }
  if (
    partitionKey(deletion.file.partition) !==
    (dataPartition ?? partitionKey(data.file.partition))
  ) {
    return 'tuple';
  }
}
