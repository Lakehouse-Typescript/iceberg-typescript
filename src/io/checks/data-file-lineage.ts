import type { EncryptionOptions } from '../../encryption/index.js';
import { IcebergError } from '../../errors.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import {
  lineageFields, type Field, type FormatVersion, type Schema,
} from '../../metadata/index.js';
import { fileRowCountCheck } from './data-file-count.js';
import type { FileIO } from '../files/file-io.js';
import { readRows } from '../read/data-file.js';
import { onFileRowCount, type ReadProjection } from '../read/projection.js';

export async function checkUnassignedFileLineage(
  io: FileIO,
  file: ContentFileDescriptor,
  encryption: EncryptionOptions | undefined,
  projection?: Pick<ReadProjection, 'nameMapping' | 'orc'>,
  signal?: AbortSignal,
  version: FormatVersion = 3,
): Promise<void> {
  const lineage = lineageFields([], version);
  const schema: Schema = { type: 'struct', 'schema-id': 0, fields: lineage };
  const lineageIds = new Set(lineage.map((field) => field.id));
  let stored: Field[] = file.columnFiles?.length ? lineage : [];
  signal?.throwIfAborted();
  for await (const row of readRows(io, file, schema, {
    ...projection,
    orcUnmaskedFieldIds: lineageIds,
    [onFileRowCount]: fileRowCountCheck(file),
    validateStoredSchema(hasField) {
      stored = lineage.filter((field) => hasField([field.id]));
    },
    resolveSchema: () => stored.length ? { ...schema, fields: stored } : null,
  }, encryption)) {
    signal?.throwIfAborted();
    if (stored.some((field) => row[field.name] != null)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Data file must have unassigned row lineage: ${file.path}`,
      );
    }
  }
}
