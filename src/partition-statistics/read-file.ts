import type { Row } from '../rows/index.js';
import { integer, asLong, object } from '../metadata/index.js';
import { nullableInt, nullableLong } from '../metadata/schema/values.js';
import type { FileIO } from '../io/files/file-io.js';
import type { PartitionStatisticsFile, Schema } from '../metadata/index.js';
import type { ReadProjection } from '../io/read/projection.js';
import { orcKeyLocation } from '../orc/read/encryption.js';
import { IcebergError } from '../errors.js';
import { decodeRows } from '../avro/projection/index.js';
import { decodeAvro } from '../avro/container/index.js';
import { openRangeFile } from '../io/files/file-io.js';
import type { PartitionStatistics } from './model.js';

export function readStatisticsRow(
  row: Row,
): PartitionStatistics {
  return {
    partition: object(row.partition, 'statistics partition'),
    spec_id: integer(row.spec_id, 'spec_id'),
    data_record_count: asLong(row.data_record_count, 'data_record_count'),
    data_file_count: integer(row.data_file_count, 'data_file_count'),
    total_data_file_size_in_bytes: asLong(
      row.total_data_file_size_in_bytes,
      'total_data_file_size_in_bytes',
    ),
    position_delete_record_count: nullableLong(
      row.position_delete_record_count, 'position_delete_record_count',
    ),
    position_delete_file_count: nullableInt(
      row.position_delete_file_count, 'position_delete_file_count',
    ),
    equality_delete_record_count: nullableLong(
      row.equality_delete_record_count, 'equality_delete_record_count',
    ),
    equality_delete_file_count: nullableInt(
      row.equality_delete_file_count, 'equality_delete_file_count',
    ),
    total_record_count: nullableLong(
      row.total_record_count, 'total_record_count',
    ),
    last_updated_at: nullableLong(row.last_updated_at, 'last_updated_at'),
    last_updated_snapshot_id: nullableLong(
      row.last_updated_snapshot_id, 'last_updated_snapshot_id',
    ),
    ...(row.dv_count !== undefined && {
      dv_count: integer(row.dv_count, 'dv_count'),
    }),
  };
}

export async function* readStatisticsFile(
  io: FileIO,
  descriptor: PartitionStatisticsFile,
  schema: Schema,
  projection: ReadProjection,
): AsyncGenerator<Row, void, unknown> {
  const path = descriptor['statistics-path'];
  const size = descriptor['file-size-in-bytes'];
  const format = path.split('.').at(-1)?.toLowerCase();
  const orcProjection =
    format === 'orc' && projection.orc
      ? { ...projection, orc: orcKeyLocation(projection.orc, path) }
      : projection;
  const read = async () => {
    const bytes = await io.read(path);
    if (BigInt(bytes.length) !== size) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected partition statistics file length in ${path}`,
      );
    }
    return bytes;
  };
  switch (format) {
    case 'avro':
      yield* decodeRows(decodeAvro(await read()), schema, projection);
      return;
    case 'parquet': {
      const { decodeParquet, decodeParquetFile } =
        await import('../parquet/index.js');
      const ranges = await openRangeFile(io, path, size);
      yield* ranges
        ? decodeParquetFile(ranges, schema, projection)
        : await decodeParquet(await read(), schema, projection);
      return;
    }
    case 'orc': {
      const { decodeOrc, decodeOrcFile, orcBufferFile } =
        await import('../orc/index.js');
      const ranges = await openRangeFile(io, path, size);
      if (ranges) {
        yield* decodeOrcFile(ranges, schema, orcProjection);
      } else {
        const bytes = await read();
        yield* orcProjection.orc?.keyProvider
          ? decodeOrcFile(orcBufferFile(bytes), schema, orcProjection)
          : decodeOrc(bytes, schema, orcProjection);
      }
      return;
    }
    default:
      await read();
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported partition statistics format in ${path}`,
      );
  }
}
