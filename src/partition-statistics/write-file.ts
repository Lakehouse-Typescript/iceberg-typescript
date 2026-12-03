import { WRITE_FORMAT } from '../table/properties.js';
import type { WritableFileIO, FileIO } from '../io/files/file-io.js';
import type { TableMetadata, PartitionStatisticsFile }
  from '../metadata/index.js';
import { selectSnapshot, asLong } from '../metadata/index.js';
import { avroWriteCollectionLimit, encodeRows } from '../avro/table/writer.js';
import { childLocation } from '../io/locations/data-location.js';
import { randomUUID } from 'node:crypto';
import type {
  WritePartitionStatisticsOptions,
} from './model.js';
import { collectPartitionStatistics } from './collect.js';
import { statsSchema } from './schema.js';

export async function stagePartitionStatistics(
  io: WritableFileIO,
  table: TableMetadata,
  root: string,
  options: WritePartitionStatisticsOptions,
): Promise<PartitionStatisticsFile | undefined> {
  const prepared = await preparePartitionStatistics(io, table, root, options);
  if (!prepared) {
    return;
  }
  await io.write(prepared.file['statistics-path'], prepared.bytes);
  return prepared.file;
}

export async function preparePartitionStatistics(
  io: FileIO,
  table: TableMetadata,
  root: string,
  options: WritePartitionStatisticsOptions,
): Promise<{ file: PartitionStatisticsFile; bytes: Uint8Array } | undefined> {
  const snapshot = selectSnapshot(table, options);
  if (!snapshot) {
    return;
  }
  const id = snapshot['snapshot-id'];
  const { rows, fields } = await collectPartitionStatistics(
    io,
    table,
    snapshot,
    options,
    true,
  );
  if (!rows.length) {
    return;
  }
  const schema = statsSchema(table, fields, true);
  const hasFields = fields.some((field) => field.type !== 'unknown');
  const preferred = table.properties?.[WRITE_FORMAT]?.toLowerCase();
  const format =
    options.format ??
    (() => {
      if (preferred === 'orc') {
        return 'orc';
      }
      if (hasFields && preferred !== 'avro') {
        return 'parquet';
      }
      return 'avro';
    })();
  let bytes: Buffer<ArrayBufferLike> | Uint8Array<ArrayBufferLike>;
  if (format === 'orc') {
    bytes = (await import('../orc/write/index.js')).encodeOrc(
      schema,
      rows,
      table.properties,
    ).bytes;
  } else if (format === 'avro') {
    bytes = encodeRows(schema, rows, undefined, undefined, {
      maxCollectionItems: avroWriteCollectionLimit(table.properties),
    });
  } else {
    bytes = (await import('../parquet/index.js')).encodeParquet(schema, rows);
  }
  const path = childLocation(
    root,
    `partition-stats-${id}-${randomUUID()}.${format}`,
  );
  return {
    file: {
      'snapshot-id': id,
      'statistics-path': path,
      'file-size-in-bytes': asLong(
        bytes.length,
        'partition statistics file size',
      ),
    },
    bytes,
  };
}
