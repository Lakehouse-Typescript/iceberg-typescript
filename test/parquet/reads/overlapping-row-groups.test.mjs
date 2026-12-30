import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeParquet,
  decodeParquetFile,
  encodeParquet,
} from 'iceberg-typescript/parquet';
import {
  compactStruct, readCompactStruct,
} from '../../../dist/parquet/thrift.js';

test('rejects overlapping row groups in both Parquet readers', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const bytes = Buffer.from(
    encodeParquet(
      schema,
      [1, 2, 3, 4].map((id) => ({ id })),
    ),
  );
  const footerStart = bytes.length - 8 - bytes.readUInt32LE(bytes.length - 8);
  const footer = readCompactStruct({
    view: new DataView(bytes.buffer, bytes.byteOffset + footerStart),
    offset: 0,
  });
  footer.field_4.push(footer.field_4[0], footer.field_4[0]);
  footer.field_3 = 12n;
  const encoded = compactStruct(footer);
  const trailer = Buffer.alloc(8);
  trailer.writeUInt32LE(encoded.length);
  trailer.write('PAR1', 4);
  const damaged = Buffer.concat([
    bytes.subarray(0, footerStart),
    encoded,
    trailer,
  ]);
  const file = {
    size: damaged.length,
    async read(offset, length) {
      return damaged.subarray(offset, offset + length);
    },
  };
  await assert.rejects(decodeParquet(damaged, schema), {
    icebergCode: 'CORRUPT_DATA',
  });
  await assert.rejects(Array.fromAsync(decodeParquetFile(file, schema)), {
    icebergCode: 'CORRUPT_DATA',
  });
});
