import { IcebergError } from '../../errors.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { Schema } from '../../metadata/index.js';
import type { FileIO } from '../files/file-io.js';
import { readRowBatches } from '../read/data-file.js';
import { onFileRowCount, type ReadProjection } from '../read/projection.js';

const emptySchema: Schema = { type: 'struct', 'schema-id': 0, fields: [] };

export function fileRowCountCheck(
  file: ContentFileDescriptor,
): (actual: bigint) => void {
  return (actual) => {
    if (actual !== file.recordCount) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected row count in ${file.path}: expected ${file.recordCount
        }, found ${actual}`,
      );
    }
  };
}

export async function checkDataFileRowCount(
  io: FileIO,
  file: ContentFileDescriptor,
  encryption: EncryptionOptions | undefined,
  projection?: ReadProjection,
): Promise<void> {
  const check = fileRowCountCheck(file);
  let counted = false;
  const batches = readRowBatches(io, file, emptySchema, {
    ...projection,
    resolveSchema: () => null,
    [onFileRowCount](actual) {
      check(actual);
      counted = true;
    },
  }, encryption);
  try {
    const { done } = await batches.next();
    if (done && counted) {
      return;
    }
    throw new IcebergError(
      'INTERNAL_ERROR', `Failed to verify the row count in ${file.path}`,
    );
  } finally {
    await batches.return();
  }
}
