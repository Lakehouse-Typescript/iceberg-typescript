import type { FileIO } from '../io/file-io.js';
import { schemaFor, selectSnapshot } from '../metadata/index.js';
import type { TableMetadata } from '../metadata/index.js';
import { checkBatchSize, scanLimit } from './options.js';
import type { ColumnScanOptions } from './options.js';
import {
  resolveScanMetadataColumns, scanMetadataColumns,
} from './metadata-columns.js';
import { scanSchema } from './planning/scan-schema.js';
import type { FileScanTask } from './planning/plan-types.js';
import { scanResult } from './snapshot-output.js';
import type { ColumnOutput } from './table-output.js';

export async function* scanWithColumnOutput<T>(
  io: FileIO,
  metadata: TableMetadata,
  options: ColumnScanOptions,
  output: ColumnOutput<T>,
  tasks?: readonly FileScanTask[],
): AsyncGenerator<T, void, unknown> {
  options.signal?.throwIfAborted();
  const snapshot = selectSnapshot(metadata, options);
  const schema = snapshot
    ? scanSchema(metadata, snapshot, options)
    : schemaFor(metadata);
  if (options.batchSize !== undefined) {
    checkBatchSize(options.batchSize);
  }
  const limit = scanLimit(options.limit);
  const metadataColumns =
    snapshot && limit !== 0
      ? await resolveScanMetadataColumns(
          io, metadata, schema, options, snapshot,
        )
      : scanMetadataColumns(metadata, schema, options);
  const projection = metadataColumns?.hasProjection
    ? metadataColumns.schema
    : schema;
  yield* scanResult(io, metadata, options, output(projection, options), {
    tasks,
    metadataColumns,
  });
}
