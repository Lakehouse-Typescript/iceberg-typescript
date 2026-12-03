import { traceFileRanges } from '../runtime/test-files.mjs';
import { parquetMetadata } from '../parquet/parquet-fixtures.mjs';
import { IcebergTable } from '../../dist/index.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { openRangeFile } from '../../dist/io/files/file-io.js';
import { openModularParquet } from '../../dist/parquet/encryption.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'payload', type: 'variant', required: false },
    { id: 3, name: 'padding', type: 'string', required: true },
  ],
};

const properties = {
  'write.parquet.shred-variants': 'true',
  'write.parquet.variant-inference-buffer-size': '30',
  'write.parquet.compression-codec': 'uncompressed',
  'write.parquet.row-group-size-bytes': '8500',
  'parquet.enable.dictionary': 'false',
};

const empty = Uint8Array.of(1, 0, 0);

const scalar = (value) => ({ metadata: empty, value });

const extract = (path = [], type = 'long') => ({
  type: 'extract',
  source: { type: 'reference', id: 2 },
  path,
  'data-type': type,
});

const compare = (op, left, value) => ({
  op,
  left,
  right: { type: 'literal', value },
});

function long(value) {
  const bytes = Buffer.alloc(9);
  bytes[0] = 24;
  bytes.writeBigInt64LE(BigInt(value), 1);
  return bytes;
}

async function observeReads(table, encryption) {
  const [{ file }] = await table.planFiles({ encryption });
  const reads = [];
  const io = traceFileRanges(localFileIO, file.path, reads);
  const metadata = encryption
    ? (
        await openModularParquet(
          await openRangeFile(localFileIO, file.path, file.fileSize),
          file.keyMetadata,
          file.path,
        )
      ).metadata
    : parquetMetadata(await localFileIO.read(file.path));
  const opened = await IcebergTable.fromMetadata(table.metadataLocation, io);
  const columns = (path) =>
    metadata.row_groups.map(
      (group) =>
        group.columns.find(
          ({ meta_data: columnMetadata }) =>
            JSON.stringify(columnMetadata.path_in_schema) === JSON.stringify(path),
        ).meta_data,
    );
  const readGroups = (path) =>
    columns(path).flatMap((column, index) => {
      const offset = column.dictionary_page_offset ?? column.data_page_offset;
      return reads.some(
        ([start, end]) =>
          start <= offset && end >= offset + column.total_compressed_size,
      )
        ? [index]
        : [];
    });
  return { opened, file, metadata, columns, readGroups, reads };
}

export { compare, extract, long, observeReads, properties, scalar, schema };
