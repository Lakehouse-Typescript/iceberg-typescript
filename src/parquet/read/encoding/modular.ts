import {
  withRangeReadSignal,
  type BufferRangeFile,
} from '../../../io/files/file-io.js';
import type { Schema } from '../../../metadata/index.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import { rowsFromBatches, type RowBatch } from '../../../rows/batches.js';
import type { Row, RowStream } from '../../../rows/index.js';
import { openModularParquetFooter } from '../../encryption/footer.js';
import { parquetPageLimits } from '../limits.js';
import { parquetBatches, type ParquetFileReader } from '../scan/batches.js';

export async function openModularParquetFileReader(
  ranges: BufferRangeFile,
  keyMetadata: Uint8Array,
  location: string,
  allowCtr = false,
  maxFooterBytes?: number,
): Promise<ParquetFileReader> {
  const open = await openModularParquetFooter(
    ranges,
    keyMetadata,
    location,
    allowCtr,
    maxFooterBytes,
  );
  return async function* (schema, options = {}, signal) {
    const encryption = open(
      withRangeReadSignal(ranges, signal),
      options.parquetPruning !== undefined,
      parquetPageLimits(options.readLimits),
    );
    yield* parquetBatches(
      encryption,
      encryption.metadata,
      schema,
      options,
      {
        streamRowGroups: true,
        statistics: encryption.statistics,
        membership: encryption,
      },
    );
  };
}

export async function* decodeModularParquetBatches(
  ranges: BufferRangeFile,
  keyMetadata: Uint8Array,
  location: string,
  schema: Schema,
  options: ParquetReadProjection = {},
  allowCtr = false,
): AsyncGenerator<RowBatch, void, unknown> {
  const read = await openModularParquetFileReader(
    ranges,
    keyMetadata,
    location,
    allowCtr,
    options.readLimits?.parquetFooterBytes,
  );
  yield* read(schema, options);
}

export function decodeModularParquetFile(
  ranges: BufferRangeFile,
  keyMetadata: Uint8Array,
  location: string,
  schema: Schema,
  options: ParquetReadProjection = {},
  allowCtr = false,
): RowStream<Row, void> {
  return rowsFromBatches(
    decodeModularParquetBatches(
      ranges,
      keyMetadata,
      location,
      schema,
      options,
      allowCtr,
    ),
  );
}
