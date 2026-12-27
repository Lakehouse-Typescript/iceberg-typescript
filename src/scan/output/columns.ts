import type { FileIO } from '../../io/files/file-io.js';
import { schemaFor, selectSnapshot } from '../../metadata/index.js';
import type { TableMetadata } from '../../metadata/index.js';
import { checkBatchSize, scanLimit } from '../planning/options.js';
import type { ColumnScanOptions } from '../planning/options.js';
import {
  resolveScanMetadataColumns, scanMetadataColumns,
} from '../metadata/columns.js';
import { scanSchema } from '../planning/scan-schema.js';
import type { FileScanTask } from '../planning/plan-types.js';
import { scanResult } from './snapshot.js';
import { plannedScanOptions } from '../tasks/context.js';
import type { ColumnOutput, LazyColumnOutput } from './table.js';

export async function* scanWithColumnOutput<T>(
  io: FileIO,
  metadata: TableMetadata,
  options: ColumnScanOptions<object>,
  output: ColumnOutput<T> | LazyColumnOutput<T>,
  tasks?: readonly FileScanTask[],
): AsyncGenerator<T, void, unknown> {
  options.signal?.throwIfAborted();
  options = plannedScanOptions(options, tasks);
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
  const version = metadata['format-version'];
  const writer = typeof output === 'function'
    ? output(projection, options, version)
    : async () => (await output.load())(projection, options, version);
  yield* scanResult(io, metadata, options, writer, {
    tasks,
    metadataColumns,
  });
}
