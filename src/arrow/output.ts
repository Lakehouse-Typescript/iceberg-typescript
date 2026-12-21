import type { FormatVersion, Schema } from '../metadata/index.js';
import type { ColumnScanOptions } from '../scan/planning/options.js';
import { columnScanOutput } from '../scan/output/index.js';
import type { NativeColumnBatch, ScanOutput } from '../scan/output/index.js';
import { arrowBatchWriter } from './batches.js';
import { scanArrowLayout, type ArrowBatch } from './schema.js';

export function arrowScanOutput(
  schema: Schema,
  options: ColumnScanOptions,
  version: FormatVersion = 3,
): ScanOutput<ArrowBatch> {
  const layout = scanArrowLayout(schema, options, version);
  const { fields, uniqueFields } = layout;
  const columns = columnScanOutput(
    options.batchSize,
    options.signal,
    options.limit,
    true,
  );
  const writer = arrowBatchWriter(layout, options.signal);
  const batchSize = options.batchSize ?? 16_384;
  let emitted = false;

  function convert(batch: NativeColumnBatch): ArrowBatch {
    const result = writer.convert(batch);
    emitted = true;
    return result;
  }

  return {
    nativeColumns: true,
    ...(columns.remainingRows && { remainingRows: columns.remainingRows }),
    row(row, task, position) {
      const batch = columns.row(row, task, position);
      if (batch) {
        return convert(batch);
      }
    },
    *columns(source, exclusions, selection) {
      const arrays = source.directInts;
      if (
        arrays &&
        writer.requiredInts &&
        uniqueFields &&
        !exclusions &&
        !selection &&
        options.limit === undefined &&
        source.rowCount % batchSize === 0 &&
        !columns.hasBufferedRows() &&
        fields.length === arrays.length &&
        fields.every((field, index) => field.name === source.names[index])
      ) {
        const owned =
          source.rowCount === batchSize
            ? source.takeOwnedInts?.(batchSize)
            : undefined;
        for (let offset = 0; offset < source.rowCount; offset += batchSize) {
          const result = writer.direct(arrays, owned, offset, batchSize);
          emitted = true;
          yield result;
        }
        return;
      }
      for (const batch of columns.columns(source, exclusions, selection)) {
        yield convert(batch);
      }
    },
    finish() {
      const batch = columns.finish();
      if (batch) {
        return convert(batch);
      }
      if (!emitted) {
        return convert({ rowCount: 0, columns: {} });
      }
    },
  };
}
