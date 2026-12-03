import { IcebergError } from '../../errors.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import { readImportedVector } from '../../deletes/puffin-vector.js';
import { colocatedDeletionFile } from '../../manifests/index.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import { readVector } from '../../scan/delete-files/vectors.js';
import { checkDataFileRowCount } from './data-file-count.js';
import {
  columnFileDescriptor,
  columnFileProjection,
} from '../files/column-file.js';
import type { FileIO } from '../files/file-io.js';

interface AttachmentChecks {
  encryption?: EncryptionOptions | undefined;
  maxVectorBytes?: number | undefined;
  expectedVectorTarget?: string;
}

export async function checkFileAttachments(
  io: FileIO,
  file: ContentFileDescriptor,
  { encryption, maxVectorBytes, expectedVectorTarget }: AttachmentChecks,
): Promise<void> {
  for (const column of file.columnFiles ?? []) {
    await checkDataFileRowCount(
      io, columnFileDescriptor(column, file.recordCount),
      encryption, columnFileProjection(column),
    );
  }
  const vector = colocatedDeletionFile(file);
  if (vector) {
    const bitmap = expectedVectorTarget === undefined
      ? await readVector(io, vector, undefined, maxVectorBytes)
      : (await readImportedVector(
          io, vector, expectedVectorTarget, maxVectorBytes === undefined
            ? undefined : { readLimits: { puffinBlobBytes: maxVectorBytes } },
        )).vector;
    for (const position of bitmap.positions(file.recordCount)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Deletion vector position ${position} exceeds the row count in ` +
          file.path,
      );
    }
  }
}
