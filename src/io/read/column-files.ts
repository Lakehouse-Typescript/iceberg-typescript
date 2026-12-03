import type { EncryptionOptions } from '../../encryption/index.js';
import type { ContentFileDescriptor } from '../../manifests/model.js';
import type { Schema } from '../../metadata/index.js';
import { overlayColumnRows } from '../../rows/column-file-overlay.js';
import type { RowBatch } from '../../rows/batches.js';
import type { Row } from '../../rows/index.js';
import type { FileIO } from '../files/file-io.js';
import {
  columnFileDescriptor,
  columnFileProjection,
} from '../files/column-file.js';
import { readRows } from './data-file.js';
import { validateImportDefaults, type ReadProjection }
  from './projection.js';

const rowsPerColumnFileBatch = 1_024;

export async function* readColumnFiles(
  io: FileIO,
  base: ContentFileDescriptor,
  schema: Schema,
  columnFiles: NonNullable<ContentFileDescriptor['columnFiles']>,
  projection: ReadProjection | undefined,
  encryption: EncryptionOptions | undefined,
): AsyncGenerator<RowBatch, void, unknown> {
  const physicalProjection: ReadProjection = {
    ...(projection?.[validateImportDefaults] && {
      [validateImportDefaults]: projection[validateImportDefaults],
    }),
    ...(projection?.tableLocation !== undefined && {
      tableLocation: projection.tableLocation,
    }),
    ...(projection?.retainFileUris && { retainFileUris: true }),
    ...(projection?.nameMapping && { nameMapping: projection.nameMapping }),
    ...(projection?.identity && { identity: projection.identity }),
    ...(projection?.orc && { orc: projection.orc }),
    ...(projection?.readLimits && { readLimits: projection.readLimits }),
    ...(projection?.orcUnmaskedFieldIds && {
      orcUnmaskedFieldIds: projection.orcUnmaskedFieldIds,
    }),
    ...(projection?.parquetReadSignal && {
      parquetReadSignal: projection.parquetReadSignal,
    }),
  };
  let batch: Row[] = [];
  for await (const row of overlayColumnRows(
    schema,
    columnFiles,
    base.recordCount,
    (fragment, column) =>
      readRows(
        io,
        column === undefined
          ? base
          : columnFileDescriptor(column, base.recordCount),
        fragment,
        column === undefined
          ? physicalProjection
          : columnFileProjection(column, physicalProjection),
        encryption,
      ),
  )) {
    batch.push(row);
    if (batch.length === rowsPerColumnFileBatch) {
      yield Object.assign(batch, { rowCount: batch.length });
      batch = [];
    }
  }
  if (batch.length) {
    yield Object.assign(batch, { rowCount: batch.length });
  }
}
