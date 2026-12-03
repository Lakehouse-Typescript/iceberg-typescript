import { crc32 } from 'node:zlib';
import { parseParquetFooter } from '../../dist/parquet/read/file/footer.js';
import { compactStruct, readCompactStruct } from '../../dist/parquet/thrift.js';

export function parquetMetadata(bytes) {
  const buffer = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const footerSize = buffer.readUInt32LE(buffer.length - 8);
  return parseParquetFooter(buffer.subarray(buffer.length - 8 - footerSize, -8))
    .metadata;
}

export function parquetWithoutPageIndexes(bytes) {
  const input = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const trailer = Buffer.from(input.subarray(-8));
  const footerSize = trailer.readUInt32LE(0);
  const start = input.length - trailer.length - footerSize;
  const footer = readCompactStruct({
    view: new DataView(input.buffer, input.byteOffset + start, footerSize),
    offset: 0,
  });
  for (const group of footer.field_4) {
    for (const chunk of group.field_1) {
      delete chunk.field_4;
      delete chunk.field_5;
      delete chunk.field_6;
      delete chunk.field_7;
    }
  }
  const encoded = compactStruct(footer);
  trailer.writeUInt32LE(encoded.length);
  return Buffer.concat([input.subarray(0, start), encoded, trailer]);
}

export function readOffsetIndex(reader) {
  const index = readCompactStruct(reader);
  return {
    page_locations: index.field_1.map((location) => ({
      offset: location.field_1,
      compressed_page_size: location.field_2,
      first_row_index: location.field_3,
    })),
  };
}

export function readColumnIndex(reader) {
  const index = readCompactStruct(reader);
  return {
    null_pages: index.field_1,
    min_values: index.field_2,
    max_values: index.field_3,
    null_counts: index.field_5,
  };
}

export function parquetV1Page(
  payload,
  count,
  encoding = 0,
  uncompressedSize = payload.length,
) {
  return {
    count,
    encoding,
    bytes: Buffer.concat([
      compactStruct({
        field_1: 0,
        field_2: uncompressedSize,
        field_3: payload.length,
        field_4: crc32(payload) | 0,
        field_5: { field_1: count, field_2: encoding, field_3: 3, field_4: 3 },
      }),
      payload,
    ]),
  };
}

export function parquetFixture(schema, columns, rows) {
  const parts = [Buffer.from('PAR1')];
  let offset = 4;
  const chunks = columns.map(({ path, type, pages, dictionary, codec = 0 }) => {
    const start = BigInt(offset);
    let count = 0;
    let size = dictionary?.length ?? 0;
    if (dictionary) {
      parts.push(dictionary);
    }
    for (const page of pages) {
      parts.push(page.bytes);
      count += page.count;
      size += page.bytes.length;
    }
    offset += size;
    return {
      field_2: start,
      field_3: {
        field_1: type,
        field_2: [...new Set([
          ...(dictionary ? [0] : []), ...pages.map((page) => page.encoding),
        ])],
        field_3: path,
        field_4: codec,
        field_5: BigInt(count),
        field_6: BigInt(size),
        field_7: BigInt(size),
        field_9: start + BigInt(dictionary?.length ?? 0),
        ...(dictionary && { field_11: start }),
      },
    };
  });
  const footer = compactStruct({
    field_1: 1,
    field_2: [
      {
        field_4: 'table',
        field_5: new Set(columns.map((column) => column.path[0])).size,
      },
      ...schema,
    ],
    field_3: BigInt(rows),
    field_4: [
      { field_1: chunks, field_2: BigInt(offset - 4), field_3: BigInt(rows) },
    ],
  });
  const trailer = Buffer.alloc(8);
  trailer.writeUInt32LE(footer.length);
  trailer.write('PAR1', 4);
  return Buffer.concat([...parts, footer, trailer]);
}

export function parquetWithoutFieldIds(values) {
  const columns = Object.entries(values).map(([name, value]) => {
    const payload = Buffer.alloc(8);
    payload.writeBigInt64LE(value);
    return { path: [name], type: 2, pages: [parquetV1Page(payload, 1)] };
  });
  return parquetFixture(
    columns.map(({ path: [name], type }) => ({
      field_1: type,
      field_3: 0,
      field_4: name,
    })),
    columns,
    1,
  );
}
