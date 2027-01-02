import { yieldToIO, type BufferRangeFile } from '../../../io/files/file-io.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import { hasParquetPageLimits } from '../../../io/read/limits.js';
import type { Schema } from '../../../metadata/index.js';
import type { RowBatch } from '../../../rows/batches.js';
import { openLeadingParquet } from './leading.js';
import { parquetRangeCache } from '../file/ranges.js';
import { canReadFlatCapture } from '../plaintext-capture.js';
import {
  decodeOpenedLeadingParquet,
  flatParquetFileBytes,
  loadBatchReader,
} from '../plaintext-reader.js';

export async function* decodeMergedLeadingParquet(
  ranges: BufferRangeFile,
  schema: Schema,
  options: ParquetReadProjection,
  bufferSmallGroups: boolean,
  window: number,
): AsyncGenerator<RowBatch, void, unknown> {
  const opening = openLeadingParquet(
    ranges,
    window,
    options.parquetReadSignal,
    options.readLimits?.parquetFooterBytes,
  );
  if (canReadProjectedFlat(ranges, schema, options)) {
    const [{ entry, leading }, { readProjectedFlatParquet }] =
      await Promise.all([
        opening,
        yieldToIO().then(() => import('../scan/captured-flat.js')),
      ]);
    const source = parquetRangeCache(
      leading.file,
      entry.suffixOffset,
      entry.suffix,
    );
    let batch: RowBatch | undefined;
    try {
      batch = await readProjectedFlatParquet(
        source,
        entry.metadata,
        schema,
        options,
        entry.start,
        leading.signal,
      );
    } catch (error) {
      await leading.ensure();
      throw error;
    }
    if (batch) {
      await leading.ensure();
      yield batch;
      return;
    }
    yield* decodeOpenedLeadingParquet(
      { entry, leading },
      schema,
      options,
      bufferSmallGroups,
    );
    return;
  }
  const readBatches = loadBatchReader(true);
  yield* decodeOpenedLeadingParquet(
    await opening,
    schema,
    options,
    bufferSmallGroups,
    await readBatches,
  );
}

function canReadProjectedFlat(
  ranges: BufferRangeFile,
  schema: Schema,
  options: ParquetReadProjection,
): boolean {
  return (
    ranges.size <= flatParquetFileBytes &&
    schema.fields.length <= 4 &&
    canReadFlatCapture(schema, options) &&
    !hasParquetPageLimits(options.readLimits)
  );
}
