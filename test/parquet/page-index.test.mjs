import { traceFileRanges } from '../runtime/test-files.mjs';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setImmediate as nextTick } from 'node:timers/promises';
import { crc32 } from 'node:zlib';
import {
  parquetFixture,
  parquetMetadata,
  parquetV1Page,
  readColumnIndex,
  readOffsetIndex,
} from './parquet-fixtures.mjs';
import { parquetSchema } from '../../dist/parquet/schema.js';
import { ByteWriter } from '../../dist/parquet/write/pages/byte-writer.js';
import { writePageHeader } from '../../dist/parquet/write/pages/page-header.js';
import { parquetPageTypes } from '../../dist/parquet/format.js';
import {
  decodeParquet,
  decodeParquetFileRows,
  encodeParquet,
} from 'iceberg-typescript/parquet';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import {
  openRangeFile, scanRangeOpeners,
} from '../../dist/io/files/file-io.js';
import { encodeSingleValue } from '../../dist/metrics/index.js';
import {
  decodeParquetFile,
  decodeParquetFileBatches,
} from '../../dist/parquet/index.js';
import { decodeParquetDictionary } from '../../dist/parquet/dictionary.js';
import { writeDeltaInt64 } from '../../dist/parquet/delta.js';
import { openModularParquet } from '../../dist/parquet/encryption.js';
import { FlatParquetRows } from '../../dist/parquet/write/column/flat-rows.js';
import {
  parseParquetFooter,
  readParquetFooter,
} from '../../dist/parquet/read/file/footer.js';
import { writeRleBitPackedHybrid } from '../../dist/parquet/hybrid-encoding.js';
import {
  encodeNestedValues,
} from '../../dist/parquet/write/column/nested-values.js';
import { readParquetAlp } from '../../dist/parquet/read/encoding/alp.js';
import { ParquetReadCursor } from '../../dist/parquet/read/file/cursor.js';
import {
  readParquetDeltaInt64,
  readParquetHybrid,
  unpackParquetBits32,
} from '../../dist/parquet/read/encoding/packed.js';
import {
  planParquetProjectionPages,
  selectParquetPages,
} from '../../dist/parquet/page-index.js';
import { ParquetScanCache } from '../../dist/parquet/read/scan-cache.js';
import { compactStruct, readCompactStruct } from '../../dist/parquet/thrift.js';
import { encodeParquetForRoll } from '../../dist/parquet/write/index.js';
import { bindPredicate } from '../../dist/predicate/index.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'a', type: 'int', required: false },
    { id: 2, name: 'b', type: 'double', required: false },
  ],
};

test(
  'Parquet compact Thrift preserves signed limits and validates encoded lengths',
  () => {
    const read = (bytes) =>
      readCompactStruct({
        view: new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength),
        offset: 0,
      });
    const value = {
      field_1: -2147483648,
      field_2: 2147483647,
      field_3: -(2n ** 63n),
      field_4: 2n ** 63n - 1n,
      field_21: [false, true],
      field_22: { field_1: Uint8Array.of(0, 255) },
    };
    assert.deepEqual(read(compactStruct(value)), value);
    const unordered = {
      ...Object.fromEntries(Object.entries(value).reverse()),
      field_8: undefined,
    };
    assert.deepEqual(compactStruct(unordered), compactStruct(value));
    assert.deepEqual(read(Uint8Array.of(0x19, 0x22, 0, 1, 0)), {
      field_1: [false, true],
    });
    assert.throws(
      () => read(Uint8Array.of(0x15, 0x80, 0x80, 0x80, 0x80, 0x10, 0)),
      /exceeds 32 bits/,
    );
    assert.throws(
      () => read(Uint8Array.from([0x16, ...Array(9).fill(0x80), 2])),
      /exceeds 64 bits/,
    );
    assert.throws(
      () => read(Uint8Array.from([0x16, ...Array(9).fill(0x80)])),
      { icebergCode: 'CORRUPT_DATA' },
    );
    assert.throws(
      () => read(Uint8Array.of(0x19, 0xf3, 0x10, 0)),
      /list length/,
    );
    assert.throws(() => read(Uint8Array.of(0x18, 0x02, 0)), /binary length/);
    const boundaries = [27n, 31n, 32n, 34n, 52n, 53n, 62n].flatMap((bit) => {
      const edge = 1n << bit;
      return [-edge - 1n, -edge, -edge + 1n, edge - 1n, edge, edge + 1n];
    });
    assert.deepEqual(read(compactStruct({ field_1: boundaries })), {
      field_1: boundaries,
    });
  },
);

test('Parquet footer parsing preserves binary and exact decimal bounds', () => {
  const shape = {
    ...schema,
    fields: [
      { id: 1, name: 'bytes', type: 'binary', required: true },
      { id: 2, name: 'amount', type: 'decimal(18,2)', required: true },
    ],
  };
  const bytes = Buffer.from(
    encodeParquet(shape, [
      { bytes: Uint8Array.of(0xff, 0x00), amount: '-9007199254740993.01' },
    ]),
  );
  const length = bytes.readUInt32LE(bytes.length - 8);
  const footer = bytes.subarray(bytes.length - 8 - length, -8);
  const { metadata, statistics } = parseParquetFooter(footer);
  assert.equal(metadata.num_rows, 1n);
  const [binary, decimal] = metadata.row_groups[0].columns.map(
    (chunk) => chunk.meta_data.statistics,
  );
  assert.deepEqual([...binary.min_value], [255, 0]);
  assert.equal(decimal.min_value, -900719925474099301n);
  assert.deepEqual([...statistics.groups[0][0].minValue], [255, 0]);
  assert.throws(
    () => parseParquetFooter(Buffer.concat([footer, Buffer.of(0x15)])),
    /Unexpected bytes after Parquet footer/,
  );
});

test('reports a truncated compact footer value as corrupt data', () => {
  const incompleteVersion = Uint8Array.of(0x15, 0x80);
  assert.throws(() => parseParquetFooter(incompleteVersion), {
    icebergCode: 'CORRUPT_DATA',
  });
});

test('validates Parquet page field widths before writing the header', () => {
  const max = 0x7fff_ffff;
  const header = {
    type: 'DATA_PAGE_V2',
    encoding: 'PLAIN',
    uncompressedSize: max,
    compressedSize: max,
    valueCount: max,
    nullCount: 0,
    rowCount: max,
    definitionLength: 1,
    repetitionLength: 0,
    checksum: -1,
  };
  const writer = new ByteWriter();
  writePageHeader(writer, header);
  const page = readCompactStruct({
    view: writer.view,
    offset: 0,
  });
  assert.equal(page.field_2, max);
  assert.equal(page.field_3, max);
  assert.equal(page.field_4, -1);
  assert.equal(page.field_8.field_1, max);
  assert.equal(page.field_8.field_3, max);
  const written = writer.offset;
  for (const field of [
    'uncompressedSize', 'compressedSize', 'valueCount',
    'rowCount', 'nullCount', 'definitionLength', 'repetitionLength',
  ]) {
    assert.throws(() => writePageHeader(writer, {
      ...header, [field]: max + 1,
    }), {
      icebergCode: 'DATA_SIZE_LIMIT',
    });
    assert.equal(writer.offset, written);
  }
});

test('orders Parquet string bounds by their encoded UTF-8 bytes', () => {
  const shape = {
    ...schema,
    fields: [{ id: 1, name: 'text', type: 'string', required: true }],
  };
  const rows = ['😁', '\ue000', '\ufffc', '😀'].map((text) => ({ text }));
  const bytes = encodeParquet(shape, rows, {
    'write.parquet.encoding.column.text': 'plain',
  });
  const { meta_data: column } = parquetMetadata(bytes).row_groups[0].columns[0];
  assert.equal(Buffer.from(column.statistics.min_value).toString(), '\ue000');
  assert.equal(Buffer.from(column.statistics.max_value).toString(), '😁');
});

test('orders binary Parquet page bounds by unsigned bytes', async () => {
  const shape = {
    ...schema,
    fields: [{ id: 1, name: 'payload', type: 'binary', required: false }],
  };
  const pages = [
    [[0x80], [0x80, 0x00], [], [0xff]],
    [[0x80, 0x00], [0x80], [0x80, 0xff], [0x80, 0x01]],
  ];
  const rows = pages.flatMap((values) =>
    Array.from({ length: 32 }, (_, row) => ({
      payload: row === 4 ? null : Uint8Array.from(values[row % values.length]),
    })),
  );
  for (const encoding of [undefined, 'plain']) {
    const bytes = encodeParquet(shape, rows, {
      'write.parquet.page-row-limit': '32',
      ...(encoding && { 'write.parquet.encoding.column.payload': encoding }),
    });
    const [column] = parquetMetadata(bytes).row_groups[0].columns;
    assert.equal(
      column.meta_data.encodings.includes('RLE_DICTIONARY'),
      encoding === undefined,
    );
    const index = readColumnIndex({
      view: new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength),
      offset: Number(column.column_index_offset),
    });
    assert.deepEqual(index.min_values.map((value) => [...value]), [[], [0x80]]);
    assert.deepEqual(index.max_values.map((value) => [...value]), [
      [0xff],
      [0x80, 0xff],
    ]);
    assert.deepEqual(index.null_counts, [1n, 1n]);
    assert.deepEqual(await decodeParquet(bytes, shape), rows);
  }
});

test('keeps plain Parquet UTF-8 values and byte ordering', async () => {
  const shape = {
    ...schema,
    fields: [{ id: 1, name: 'text', type: 'string', required: true }],
  };
  const privateUse = String.fromCodePoint(0xe000);
  const supplementary = String.fromCodePoint(0x10000);
  const rows = [
    { text: 'café' },
    { text: supplementary + 'abc' },
    { text: privateUse + '雪' },
  ];
  const bytes = encodeParquet(shape, rows, {
    'write.parquet.encoding.column.text': 'plain',
    'write.parquet.page-row-limit': '2',
  });
  const [column] = parquetMetadata(bytes).row_groups[0].columns;
  assert.deepEqual(await decodeParquet(bytes, shape), rows);
  assert.equal(
    String(new TextDecoder().decode(column.meta_data.statistics.max_value)),
    supplementary + 'abc',
  );
});

test(
  'Parquet hybrid packing preserves unsigned indices and padded runs',
  () => {
    const widths = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 15, 16, 23, 24,
      27, 29, 31, 32];
    for (const width of widths) {
      const limit = 2 ** width - 1;
      const first = [0, limit, 1, limit, 0, limit, 1, limit];
      const last = [limit, 0];
      const writer = new ByteWriter();
      writeRleBitPackedHybrid(
        writer,
        [...first, ...Array(12).fill(0), ...last],
        width,
      );
      const packed = (group) => {
        const result = new Uint8Array(width);
        let position = 0;
        for (const value of group) {
          for (let bit = 0; bit < width; bit++, position++) {
            result[position >> 3] |= ((value >>> bit) & 1) << (position & 7);
          }
        }
        return result;
      };
      assert.deepEqual(
        [...writer.getBytes()],
        [
          3,
          ...packed(first),
          24,
          ...new Uint8Array(Math.ceil(width / 8)),
          3,
          ...packed(last),
        ],
        `width ${width}`,
      );
      const values = new Uint32Array(22);
      readParquetHybrid(writer.getBytes(), width, values);
      assert.deepEqual(
        [...values],
        [...first, ...Array(12).fill(0), ...last],
        `width ${width}`,
      );
      const tail = packed(last).subarray(
        0,
        Math.ceil((last.length * width) / 8),
      );
      const exact = new Uint32Array(last.length);
      unpackParquetBits32(tail, width, exact, 0, exact.length);
      assert.deepEqual([...exact], last);
      assert.throws(
        () =>
          unpackParquetBits32(tail.subarray(1), width, exact, 0, exact.length),
        /Truncated Parquet bit-packed values/,
      );
    }
  },
);

test('bounds padding to the final Parquet bit-packed run', () => {
  const padded = Uint8Array.of(9, 0xa6, 0, 0, 0);
  const values = new Uint8Array(5);
  readParquetHybrid(padded, 1, values);
  assert.deepEqual([...values], [0, 1, 1, 0, 0]);
  assert.throws(
    () => readParquetHybrid(padded.subarray(0, -1), 1, values),
    /Invalid Parquet value length/,
  );
  assert.throws(
    () => readParquetHybrid(Uint8Array.of(...padded, 2, 0), 1, values),
    /Unexpected trailing Parquet hybrid data/,
  );
  assert.throws(
    () => readParquetHybrid(Uint8Array.of(12, 1), 1, values),
    /Invalid Parquet RLE run length/,
  );
  const oversizedRun = Uint8Array.of(0x81, 0x80, 0x80, 0x80, 2);
  assert.throws(
    () => readParquetHybrid(oversizedRun, 0, values),
    /Invalid Parquet bit-packed run length/,
  );
});

test(
  'reads padded dictionary indices and definition levels written by DuckDB',
  async () => {
    const shape = {
      ...schema,
      fields: [
        { id: 1, name: 'value', type: 'string', required: true },
        { id: 2, name: 'label', type: 'string', required: false },
      ],
    };
    const bytes = await readFile(
      new URL('../fixtures/duckdb-padded-runs.parquet', import.meta.url),
    );
    const options = {
      nameMapping: shape.fields.map(({ id, name }) => ({
        'field-id': id,
        names: [name],
      })),
    };
    const expected = Array.from({ length: 25 }, (_, i) => ({
      value: (() => {
        if (i % 5 === 0) {
          return 'A';
        }
        if (i % 3 === 0) {
          return 'B';
        }
        return 'C';
      })(),
      label: (() => {
        if (i % 7 === 0) {
          return null;
        }
        if (i % 2 === 0) {
          return 'even';
        }
        return 'odd';
      })(),
    }));
    assert.deepEqual(await decodeParquet(bytes, shape, options), expected);
    const ranges = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    assert.deepEqual(
      await Array.fromAsync(decodeParquetFile(ranges, shape, options)),
      expected,
    );
  },
);

test('constant Parquet long deltas carry and wrap at 64 bits', () => {
  for (const step of [0n, 1n, -1n, 0x1000_0001n, -0x1000_0001n]) {
    const base = step < 0n ? -(1n << 63n) + 7n : (1n << 63n) - 7n;
    const values = BigInt64Array.from(
      { length: 387 },
      (_, index) => base + step * BigInt(index),
    );
    const writer = new ByteWriter();
    writeDeltaInt64(writer, values);
    const cursor = new ParquetReadCursor(writer.getBytes());
    assert.deepEqual(readParquetDeltaInt64(cursor, values.length), values);
    assert.equal(cursor.remaining, 0);
  }
});

test('delta encodes ordered long Parquet values and bounds', async () => {
  const shape = {
    ...schema,
    fields: [{ id: 1, name: 'sequence', type: 'long', required: true }],
  };
  const properties = {
    'write.parquet.compression-codec': 'uncompressed',
    'write.parquet.page-row-limit': '80',
  };
  for (const [base, step] of [
    [-(1n << 63n), 7n],
    [(1n << 63n) - 1n, -7n],
    [0x1234_5678_ffff_fff0n, 7n],
  ]) {
    const rows = Array.from({ length: 161 }, (_, row) => ({
      sequence: base + BigInt(row) * step,
    }));
    const bytes = encodeParquet(shape, rows, properties);
    const [column] = parquetMetadata(bytes).row_groups[0].columns;
    assert.deepEqual(column.meta_data.encodings, [
      'DELTA_BINARY_PACKED',
      'PLAIN',
    ]);
    const end = rows.at(-1).sequence;
    assert.equal(column.meta_data.statistics.min_value, step > 0n ? base : end);
    assert.equal(column.meta_data.statistics.max_value, step > 0n ? end : base);
    assert.deepEqual(await decodeParquet(bytes, shape), rows);

    rows[85].sequence += 1n;
    const irregular = encodeParquet(shape, rows, properties);
    const [irregularColumn] = parquetMetadata(irregular).row_groups[0].columns;
    assert.ok(
      !irregularColumn.meta_data.encodings.includes('DELTA_BINARY_PACKED'),
    );
    assert.deepEqual(await decodeParquet(irregular, shape), rows);
  }
});

test('enforces Parquet page limits for byte and indexed range reads', async (
) => {
  const shape = {
    ...schema,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const rows = Array.from({ length: 256 }, (_, id) => ({ id }));
  const bytes = encodeParquet(shape, rows, {
    'write.parquet.page-row-limit': '64',
    'write.parquet.compression-codec': 'uncompressed',
    'parquet.enable.dictionary': 'false',
  });
  const [chunk] = parquetMetadata(bytes).row_groups[0].columns;
  assert.ok(chunk.offset_index_offset);
  const reader = {
    view: new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength),
    offset: Number(chunk.meta_data.data_page_offset),
  };
  const header = readCompactStruct(reader);
  const ranges = {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
  const limits = {
    parquetStoredPageBytes: header.field_3,
    parquetDecodedPageBytes: header.field_2,
    parquetPageValues: (header.field_5 ?? header.field_8).field_1,
  };
  for (const [key, value] of Object.entries(limits)) {
    const exact = { readLimits: { [key]: value } };
    const smaller = { readLimits: { [key]: value - 1 } };
    assert.deepEqual(await decodeParquet(bytes, shape, exact), rows);
    assert.deepEqual(
      await decodeParquetFileRows(ranges, shape, { ...exact, limit: 1 }),
      rows.slice(0, 1),
    );
    const error = { icebergCode: 'DATA_SIZE_LIMIT', limitName: key };
    await assert.rejects(decodeParquet(bytes, shape, smaller), error);
    await assert.rejects(
      decodeParquetFileRows(ranges, shape, { ...smaller, limit: 1 }),
      error,
    );
  }
});

test('caps stored Parquet page bodies before decryption', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-page-limits-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const shape = {
    ...schema,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const rows = [{ id: 1 }, { id: 7 }];
  const encryption = fixtureEncryption;
  const properties = {
    'encryption.key-id': fixtureMasterKeyId,
    'write.parquet.compression-codec': 'uncompressed',
    'parquet.enable.dictionary': 'false',
  };
  const initial = await LocalTable.create(directory, shape, {
    formatVersion: 3,
    properties,
  });
  const table = await initial.append(rows, { encryption });
  const readLimits = { parquetStoredPageBytes: 8 };
  assert.deepEqual(
    await decodeParquet(
      encodeParquet(shape, rows, properties), shape, { readLimits },
    ),
    rows,
  );
  await assert.rejects(table.scan({ encryption, readLimits }).next(), {
    icebergCode: 'DATA_SIZE_LIMIT',
    message: /Parquet stored page size limit exceeded/,
  });
  assert.deepEqual(
    await Array.fromAsync(table.scan({
      encryption, readLimits: { parquetStoredPageBytes: 128 },
    })),
    rows,
  );
});

test('standalone Parquet previews skip trailing indexed pages', async () => {
  const shape = {
    ...schema,
    fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'label', type: 'string', required: true },
    ],
  };
  const rows = Array.from({ length: 1024 }, (_, id) => ({
    id,
    label: `row-${id}-` + 'x'.repeat(128),
  }));
  const bytes = encodeParquet(shape, rows, {
    'write.parquet.page-row-limit': '64',
    'write.parquet.compression-codec': 'uncompressed',
    'parquet.enable.dictionary': 'false',
  });
  let transferred = 0;
  const ranges = {
    size: bytes.length,
    async read(offset, length) {
      transferred += length;
      return bytes.subarray(offset, offset + length);
    },
  };
  const stream = (options) =>
    Array.fromAsync(decodeParquetFile(ranges, shape, options));
  const bulk = (options) => decodeParquetFileRows(ranges, shape, options);
  for (const read of [stream, bulk]) {
    transferred = 0;
    assert.deepEqual(await read({ limit: 0 }), []);
    await assert.rejects(read({ limit: -1 }), /Invalid Parquet row limit/);
    await assert.rejects(
      read({ parquetReadSignal: AbortSignal.abort() }),
      { name: 'AbortError' },
    );
    assert.equal(transferred, 0);
    assert.deepEqual(await read({ limit: 7 }), rows.slice(0, 7));
    assert.ok(transferred < bytes.length / 2);
    assert.deepEqual(await read({ limit: 7n }), rows.slice(0, 7));
    assert.deepEqual(await read({ limit: (1n << 63n) - 1n }), rows);
    assert.deepEqual(await read({ limit: rows.length + 1 }), rows);
    assert.deepEqual(await read(), rows);
  }
});

test(
  'Parquet dictionary capacity includes UTF-8 bytes and the value length prefix',
  async () => {
    const shape = {
      ...schema,
      fields: [{ id: 1, name: 'letter', type: 'string', required: true }],
    };
    const rows = Array.from({ length: 32 }, () => ({ letter: '😀' }));
    for (const limit of [7, 8]) {
      const bytes = encodeParquet(shape, rows, {
        'write.parquet.dict-size-bytes': String(limit),
      });
      const column = parquetMetadata(bytes).row_groups[0].columns[0].meta_data;
      assert.equal(column.dictionary_page_offset !== undefined, limit === 8);
      assert.deepEqual(await decodeParquet(bytes, shape), rows);
    }
  },
);

test(
  'bounds packed integers by page when the dictionary spans several pages',
  async (t) => {
    const path = await mkdtemp(
      join(tmpdir(), 'iceberg-int32-dictionary-bounds-'),
    );
    t.after(() => rm(path, { recursive: true, force: true }));
    const shape = {
      ...schema,
      fields: [{ id: 1, name: 'a', type: 'int', required: true }],
    };
    const pageRows = 4096;
    const minima = [10, -6, 3, 32];
    const rows = Array.from({ length: pageRows * minima.length }, (_, row) => ({
      a: minima[Math.floor(row / pageRows)] + (row % 3),
    }));
    const created = await LocalTable.create(path, shape, {
      properties: { 'write.parquet.page-row-limit': String(pageRows) },
    });
    const table = await created.append(rows);
    const [{ file }] = await table.planFiles();
    const bytes = await readFile(new URL(file.path));
    const [
      {
        columns: [column],
      },
    ] = parquetMetadata(bytes).row_groups;
    assert.ok(column.meta_data.dictionary_page_offset > 0n);
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const index = readColumnIndex({
      view,
      offset: Number(column.column_index_offset),
    });
    assert.deepEqual(
      index.min_values.map((value) => Buffer.from(value).readInt32LE()),
      minima,
    );
    assert.deepEqual(
      index.max_values.map((value) => Buffer.from(value).readInt32LE()),
      minima.map((value) => value + 2),
    );
  },
);

test(
  'writes large string and integer dictionaries with nulls and values missed by the sample',
  async () => {
    const shape = {
      ...schema,
      fields: [
        { id: 1, name: 'label', type: 'string', required: false },
        { id: 2, name: 'score', type: 'int', required: true },
      ],
    };
    const labels = [
      '__proto__',
      'constructor',
      'toString',
      '',
      '雪',
      '😀',
      '42',
      null,
    ];
    const rows = Array.from({ length: 24_000 }, (_, index) => ({
      label: labels[index % labels.length],
      score: index === 1 ? 52 : index % 7,
    }));
    const bytes = encodeParquet(shape, rows, {
      'write.parquet.row-group-size-bytes': '16000000',
      'write.parquet.dict-size-bytes': '256',
    });
    const groups = parquetMetadata(bytes).row_groups;
    assert.equal(groups.length, 1);
    for (const { meta_data: column } of groups[0].columns) {
      assert.ok(column.encodings.includes('RLE_DICTIONARY'));
    }
    assert.deepEqual(await decodeParquet(bytes, shape), rows);
  },
);

test(
  'reads numeric and byte-array Parquet dictionaries with and without compression',
  () => {
    const entries = [
      ['int', -2147483648],
      ['long', 2n ** 63n - 1n],
      ['float', -0],
      ['double', 1 / 3],
      ['binary', Uint8Array.of(0, 9, 255)],
      ['fixed[2]', Uint8Array.of(255, 0)],
    ];
    const fields = entries.map(([type], index) => ({
      id: index + 1,
      name: `col${index}`,
      type,
      required: true,
    }));
    const row = Object.fromEntries(
      fields.map(({ name }, index) => [name, entries[index][1]]),
    );
    for (const codec of ['uncompressed', 'snappy']) {
      const bytes = encodeParquet(
        { ...schema, fields },
        Array.from({ length: 24 }, () => row),
        {
          'write.parquet.compression-codec': codec,
        },
      );
      const metadata = parquetMetadata(bytes);
      for (const [
        index,
        { meta_data: column },
      ] of metadata.row_groups[0].columns.entries()) {
        assert.ok(column.dictionary_page_offset > 0n);
        const page = bytes.subarray(
          Number(column.dictionary_page_offset),
          Number(column.data_page_offset),
        );
        assert.deepEqual(
          [
            ...decodeParquetDictionary(
              page,
              column,
              metadata.schema[index + 1].type_length,
              {},
            ),
          ],
          [entries[index][1]],
        );
      }
    }
  },
);

test(
  'Parquet nested lists distinguish nulls, empty lists and both repetition depths',
  async () => {
    const shape = {
      ...schema,
      fields: [
        {
          id: 1,
          name: 'items',
          required: false,
          type: {
            type: 'list',
            'element-id': 2,
            'element-required': false,
            element: {
              type: 'list',
              'element-id': 3,
              'element-required': false,
              element: 'int',
            },
          },
        },
      ],
    };
    const rows = [
      { items: null },
      { items: [] },
      { items: [null, [], [1, null, 2], [3]] },
      { items: [[4, 5]] },
    ];
    for (const version of ['v1', 'v2']) {
      const bytes = encodeParquet(shape, rows, {
        'write.parquet.page-version': version,
        'write.parquet.page-row-limit': '1',
      });
      const path = [parquetSchema(parquetMetadata(bytes))];
      while (path.at(-1).children.length) {
        path.push(path.at(-1).children[0]);
      }
      assert.deepEqual(
        encodeNestedValues(
          path,
          rows.map((row) => row.items),
        ),
        {
          values: [null, null, null, null, 1, null, 2, 3, 4, 5],
          definitionLevels: [0, 1, 2, 3, 5, 4, 5, 5, 5, 5],
          repetitionLevels: [0, 0, 0, 1, 1, 2, 2, 1, 0, 2],
          maxDefinitionLevel: 5,
          maxRepetitionLevel: 2,
        },
      );
      assert.deepEqual(await decodeParquet(bytes, shape), rows);
    }
  },
);

test(
  'writes byte-stream split pages with nulls, signed zero, optional dictionaries and leaf overrides',
  async () => {
    const shape = {
      ...schema,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'reading', type: 'double', required: false },
        { id: 3, name: 'plain', type: 'float', required: true },
        { id: 4, name: 'repeated', type: 'float', required: true },
        { id: 5, name: 'tag', type: 'fixed[4]', required: false },
      ],
    };
    const values = [null, null, null, -0, 0, NaN, -Infinity, 1.5, Infinity];
    const rows = Array.from({ length: 18 }, (_, i) => ({
      id: 9_007_199_254_740_993n + BigInt(i),
      reading: values[i % values.length],
      plain: i * 0.25,
      repeated: 1.5,
      tag: i % 5 === 0 ? null : Uint8Array.of(i, 1, 2, 3),
    }));
    for (const version of ['v1', 'v2']) {
      const bytes = encodeParquet(shape, rows, {
        'write.parquet.page-version': version,
        'write.parquet.page-row-limit': '3',
        'write.parquet.compression-codec': 'zstd',
        'parquet.enable.bytestreamsplit': 'true',
        'parquet.enable.bytestreamsplit#plain': 'false',
        'parquet.enable.bytestreamsplit#id': 'true',
        'parquet.enable.bytestreamsplit#tag': 'true',
      });
      const [group] = parquetMetadata(bytes).row_groups;
      assert.deepEqual(
        group.columns.map(
          ({ meta_data: columnMetadata }) =>
            columnMetadata.encoding_stats.at(-1).encoding,
        ),
        [
          'BYTE_STREAM_SPLIT',
          'BYTE_STREAM_SPLIT',
          'PLAIN',
          'RLE_DICTIONARY',
          'BYTE_STREAM_SPLIT',
        ],
      );
      for (const {
        meta_data: columnMetadata, offset_index_offset: offsetIndexOffset,
      } of group.columns) {
        assert.equal(
          columnMetadata.encoding_stats.at(-1).page_type,
          version === 'v1' ? 'DATA_PAGE' : 'DATA_PAGE_V2',
        );
        assert.equal(columnMetadata.encoding_stats.at(-1).count, 6);
        assert.ok(offsetIndexOffset > 0n);
      }
      assert.deepEqual(await decodeParquet(bytes, shape), rows);
    }
  },
);

test(
  'uses individual Parquet codecs and levels for nested leaves in both page versions',
  async () => {
    const shape = {
      ...schema,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        {
          id: 2,
          name: 'details',
          type: {
            type: 'struct',
            fields: [
              { id: 3, name: 'fast', type: 'string', required: true },
              { id: 4, name: 'dense', type: 'string', required: true },
            ],
          },
          required: false,
        },
        { id: 5, name: 'message', type: 'string', required: false },
        { id: 6, name: 'bytes', type: 'binary', required: true },
        { id: 7, name: 'defaultCodec', type: 'int', required: true },
      ],
    };
    const text = 'a common message repeated many times '.repeat(15);
    const rows = Array.from({ length: 32 }, (_, i) => ({
      id: BigInt(i),
      details: i % 5 ? { fast: text, dense: text } : null,
      message: i % 3 ? text : null,
      bytes: Uint8Array.of(i, 42, 146),
      defaultCodec: i,
    }));
    for (const version of ['v1', 'v2']) {
      const bytes = encodeParquet(shape, rows, {
        'write.parquet.page-version': version,
        'write.parquet.page-index-enabled': 'false',
        'write.parquet.compression-codec': 'zstd',
        'write.parquet.compression-level': '22',
        'parquet.enable.dictionary': 'false',
        'write.parquet.compression-codec.column.id': 'snappy',
        'write.parquet.compression-codec.column.details.fast': 'gzip',
        'write.parquet.compression-level.column.details.fast': '0',
        'write.parquet.compression-codec.column.details.dense': 'gzip',
        'write.parquet.compression-level.column.details.dense': '9',
        'write.parquet.compression-codec.column.message': 'gzip',
        'write.parquet.compression-codec.column.bytes': 'uncompressed',
      });
      const [group] = parquetMetadata(bytes).row_groups;
      const columns = group.columns.map((column) => column.meta_data);
      assert.deepEqual(
        columns.map((column) => column.codec),
        ['SNAPPY', 'GZIP', 'GZIP', 'GZIP', 'UNCOMPRESSED', 'ZSTD'],
      );
      assert.ok(
        columns[2].total_compressed_size * 10n <
          columns[1].total_compressed_size,
      );
      assert.deepEqual(await decodeParquet(bytes, shape), rows);
    }
    const compact = encodeParquet(shape, rows.slice(0, 2), {
      'write.parquet.page-index-enabled': 'false',
      'write.parquet.compression-codec.column.id': 'gzip',
    });
    assert.equal(
      parquetMetadata(compact).row_groups[0].columns[0].meta_data.codec,
      'GZIP',
    );
  },
);

test(
  'writes sorted UTF-8 statistics for required plain strings in both Parquet page versions',
  async () => {
    const shape = {
      ...schema,
      fields: [{ id: 1, name: 'text', type: 'string', required: true }],
    };
    const rows = [
      '\u{10000}',
      '\uE000',
      '😀',
      '\uFFFF',
      '',
      'z',
      '漢字',
      'é',
    ].map((text) => ({ text }));
    for (const version of ['v1', 'v2']) {
      const bytes = encodeParquet(shape, rows, {
        'write.parquet.page-version': version,
        'write.parquet.encoding.column.text': 'PLAIN',
        'write.parquet.page-index-enabled': 'true',
        'write.parquet.page-row-limit': '2',
      });
      const metadata = parquetMetadata(bytes);
      const [
        {
          columns: [chunk],
        },
      ] = metadata.row_groups;
      const stats = chunk.meta_data.statistics;
      assert.equal(Buffer.from(stats.min_value).toString(), '');
      assert.equal(Buffer.from(stats.max_value).toString(), '😀');
      const view = new DataView(
        bytes.buffer,
        bytes.byteOffset,
        bytes.byteLength,
      );
      const index = readColumnIndex({
        view,
        offset: Number(chunk.column_index_offset),
      });
      assert.deepEqual(
        index.min_values.map((value) => Buffer.from(value).toString()),
        ['\uE000', '\uFFFF', '', 'é'],
      );
      assert.deepEqual(
        index.max_values.map((value) => Buffer.from(value).toString()),
        ['\u{10000}', '😀', 'z', '漢字'],
      );
      assert.deepEqual(await decodeParquet(bytes, shape), rows);
    }
  },
);

test(
  'keeps all-null pages and nested optional strings in the Parquet definition levels',
  async () => {
    const shape = {
      ...schema,
      fields: [
        { id: 1, name: 'text', type: 'string', required: false },
        {
          id: 2,
          name: 'items',
          type: {
            type: 'list',
            'element-id': 3,
            'element-required': false,
            element: 'string',
          },
          required: false,
        },
      ],
    };
    const rows = [
      { text: null, items: [null, '\u{10000}'] },
      { text: null, items: [] },
      { text: '\uE000', items: null },
      { text: '\u{10000}', items: ['\uE000'] },
      { text: '', items: [null] },
      { text: null, items: ['漢字', null] },
    ];
    for (const version of ['v1', 'v2']) {
      const bytes = encodeParquet(shape, rows, {
        'write.parquet.page-version': version,
        'write.parquet.encoding.column.text': 'PLAIN',
        'write.parquet.encoding.column.items.element': 'PLAIN',
        'write.parquet.page-index-enabled': 'true',
        'write.parquet.page-row-limit': '2',
      });
      const metadata = parquetMetadata(bytes);
      const [
        {
          columns: [text, items],
        },
      ] = metadata.row_groups;
      assert.equal(text.meta_data.statistics.null_count, 3n);
      assert.equal(items.meta_data.statistics.null_count, 5n);
      const view = new DataView(
        bytes.buffer,
        bytes.byteOffset,
        bytes.byteLength,
      );
      const index = readColumnIndex({
        view,
        offset: Number(text.column_index_offset),
      });
      assert.deepEqual(index.null_pages, [true, false, false]);
      assert.deepEqual(index.null_counts, [2n, 0n, 1n]);
      assert.deepEqual(
        index.max_values.map((value) => Buffer.from(value).toString()),
        ['', '\u{10000}', ''],
      );
      const itemOffsets = readOffsetIndex({
        view,
        offset: Number(items.offset_index_offset),
      });
      assert.deepEqual(
        itemOffsets.page_locations.map((page) => page.first_row_index),
        [0n, 2n, 4n],
      );
      assert.deepEqual(await decodeParquet(bytes, shape), rows);
    }
  },
);

test(
  'continues a repeated Parquet row across v1 pages without an offset index',
  async () => {
    const shape = {
      ...schema,
      fields: [
        {
          id: 1,
          name: 'items',
          required: false,
          type: {
            type: 'list',
            'element-id': 2,
            'element-required': false,
            element: 'int',
          },
        },
      ],
    };
    const levels = (values, width) => {
      const block = Buffer.alloc(5 + width);
      block.writeUInt32LE(1 + width);
      block[4] = 3;
      for (const [index, value] of values.entries()) {
        const bit = index * width;
        block[5 + (bit >>> 3)] |= value << (bit & 7);
      }
      return block;
    };
    const page = (repetitions, definitions, values) => {
      const payload = Buffer.alloc(values.length * 4);
      values.forEach((value, index) => payload.writeInt32LE(value, index * 4));
      return parquetV1Page(
        Buffer.concat([
          levels(repetitions, 1),
          levels(definitions, 2),
          payload,
        ]),
        definitions.length,
      );
    };
    const fixture = parquetFixture(
      [
        { field_3: 1, field_4: 'items', field_5: 1, field_6: 3, field_9: 1 },
        { field_3: 2, field_4: 'list', field_5: 1 },
        { field_1: 1, field_3: 1, field_4: 'element', field_9: 2 },
      ],
      [
        {
          path: ['items', 'list', 'element'],
          type: 1,
          pages: [
            page([0, 0, 0], [0, 1, 3], [5]),
            page([1, 1, 0, 1, 0], [2, 3, 3, 2, 3], [6, 7, 8]),
          ],
        },
      ],
      5,
    );
    const expected = [null, [], [5, null, 6], [7, null], [8]].map((items) => ({
      items,
    }));
    assert.deepEqual(await decodeParquet(fixture, shape), expected);
    assert.deepEqual(
      await Array.fromAsync(
        decodeParquetFile(
          {
            size: fixture.length,
            async read(offset, length) {
              return fixture.subarray(offset, offset + length);
            },
          },
          shape,
        ),
      ),
      expected,
    );
  },
);

test(
  'rejects nested Parquet leaves with conflicting parent definitions',
  async () => {
    const shape = {
      ...schema,
      fields: [
        {
          id: 1,
          name: 'pair',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 2, name: 'x', type: 'int', required: false },
              { id: 3, name: 'y', type: 'int', required: false },
            ],
          },
        },
      ],
    };
    const fixture = parquetFixture(
      [
        { field_3: 1, field_4: 'pair', field_5: 2, field_9: 1 },
        { field_1: 1, field_3: 1, field_4: 'x', field_9: 2 },
        { field_1: 1, field_3: 1, field_4: 'y', field_9: 3 },
      ],
      [1, 0].map((definition, index) => ({
        path: ['pair', ['x', 'y'][index]],
        type: 1,
        pages: [parquetV1Page(Buffer.of(2, 0, 0, 0, 2, definition), 1)],
      })),
      1,
    );
    await assert.rejects(
      decodeParquet(fixture, shape),
      /Inconsistent Parquet definition levels/,
    );
  },
);

test(
  'decodes ALP vectors with 64-bit deltas, exact exceptions and a partial tail',
  async () => {
    const first = Buffer.alloc(13 + 64 + 2 + 8);
    const minimum = -(2n ** 63n);
    first.writeUInt16LE(1, 2);
    first.writeBigInt64LE(minimum, 4);
    first[12] = 64;
    const deltas = [
      0n,
      0n,
      2n ** 64n - 1n,
      2n ** 63n,
      2n ** 63n + 1n,
      2n ** 63n - 1n,
      700n,
      9n,
    ];
    for (const [index, delta] of deltas.entries()) {
      first.writeBigUInt64LE(delta, 13 + index * 8);
    }
    first.writeUInt16LE(1, 77);
    const nan = 0x7ff8_0000_0000_0055n;
    first.writeBigUInt64LE(nan, 79);
    const second = Buffer.alloc(13);
    second[0] = 4;
    second[1] = 3;
    second.writeBigInt64LE(3335n, 4);
    const header = Buffer.of(
      0,
      0,
      3,
      9,
      0,
      0,
      0,
      8,
      0,
      0,
      0,
      8 + first.length,
      0,
      0,
      0,
    );
    const payload = Buffer.concat([header, first, second]);
    const expected = deltas
      .map((delta, index) => (index === 1 ? NaN : Number(minimum + delta)))
      .concat(333.5);
    const values = readParquetAlp(payload, 9, 'DOUBLE');
    assert.deepEqual([...values], expected);
    assert.equal(new BigUint64Array(values.buffer)[1], nan);
    const fixture = parquetFixture(
      [{ field_1: 5, field_3: 0, field_4: 'score', field_9: 1 }],
      [
        {
          path: ['score'],
          type: 5,
          pages: [parquetV1Page(payload, 9, 10)],
        },
      ],
      9,
    );
    const shape = {
      ...schema,
      fields: [{ id: 1, name: 'score', type: 'double', required: true }],
    };
    assert.deepEqual(
      await decodeParquet(fixture, shape),
      expected.map((score) => ({ score })),
    );
    const corrupt = Buffer.from(payload);
    corrupt.writeUInt16LE(8, header.length + 77);
    assert.throws(
      () => readParquetAlp(corrupt, 9, 'DOUBLE'),
      /Invalid Parquet ALP exception position/,
    );

    const single = Buffer.of(
      0,
      0,
      3,
      2,
      0,
      0,
      0,
      4,
      0,
      0,
      0,
      1,
      0,
      1,
      0,
      25,
      0,
      0,
      0,
      0,
      1,
      0,
      0,
      0,
      0,
      0x80,
    );
    assert.deepEqual([...readParquetAlp(single, 2, 'FLOAT')], [2.5, -0]);
  },
);

test(
  'writes all Parquet delta encodings in both page versions with signed limits and nested values',
  async () => {
    const shape = {
      ...schema,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'step', type: 'int', required: true },
        { id: 3, name: 'text', type: 'string', required: false },
        { id: 4, name: 'tag', type: 'fixed[8]', required: false },
        { id: 5, name: 'data', type: 'binary', required: false },
        {
          id: 6,
          name: 'items',
          type: {
            type: 'list',
            'element-id': 7,
            'element-required': false,
            element: 'long',
          },
          required: false,
        },
        { id: 8, name: 'score', type: 'double', required: false },
      ],
    };
    const longs = [
      -9_223_372_036_854_775_808n,
      9_223_372_036_854_775_807n,
      0n,
      -1n,
    ];
    const ints = [-2147483648, 2147483647, 0, -1];
    const rows = Array.from({ length: 303 }, (_, i) => ({
      id: longs[i % longs.length],
      step: ints[i % ints.length],
      text: i < 137 ? null : 'shared prefix 🌲/' + String(i).padStart(6, '0'),
      tag:
        i % 8 ? Uint8Array.of(12, 21, 33, 45, 56, 67, i >> 8, i & 255) : null,
      data:
        i % 5
          ? Uint8Array.from({ length: i % 13 }, (_, index) => index + 1)
          : null,
      items: (() => {
        if (i % 5) {
          return [longs[i % longs.length], null, BigInt(i)];
        }
        if (i % 10) {
          return [];
        }
        return null;
      })(),
      score: i % 2 ? -0 : 0,
    }));
    const properties = {
      'write.parquet.page-row-limit': '137',
      'write.parquet.compression-codec': 'zstd',
      'write.parquet.encoding.column.id': 'delta-binary-packed',
      'write.parquet.encoding.column.step': 'DELTA_BINARY_PACKED',
      'write.parquet.encoding.column.text': 'delta-byte-array',
      'write.parquet.encoding.column.tag': 'delta-byte-array',
      'write.parquet.encoding.column.data': 'delta-length-byte-array',
      'write.parquet.encoding.column.items.element': 'delta-binary-packed',
      'parquet.enable.bytestreamsplit': 'true',
      'write.parquet.encoding.column.score': 'plain',
    };
    for (const version of ['v1', 'v2']) {
      const bytes = encodeParquet(shape, rows, {
        ...properties,
        'write.parquet.page-version': version,
      });
      const [group] = parquetMetadata(bytes).row_groups;
      const columns = group.columns.map(({ meta_data: column }) => column);
      assert.deepEqual(
        columns.map((column) => column.encoding_stats.at(-1).encoding),
        [
          'DELTA_BINARY_PACKED',
          'DELTA_BINARY_PACKED',
          'DELTA_BYTE_ARRAY',
          'DELTA_BYTE_ARRAY',
          'DELTA_LENGTH_BYTE_ARRAY',
          'DELTA_BINARY_PACKED',
          'PLAIN',
        ],
      );
      assert.ok(
        columns.every((column) => column.dictionary_page_offset === undefined),
      );
      assert.ok(
        columns.every(
          (column) =>
            column.encoding_stats.at(-1).page_type ===
            (version === 'v1' ? 'DATA_PAGE' : 'DATA_PAGE_V2'),
        ),
      );
      assert.deepEqual(await decodeParquet(bytes, shape), rows);
      const flat = {
        ...shape,
        fields: shape.fields.filter((field) => field.name !== 'items'),
      };
      assert.deepEqual(
        await decodeParquet(bytes, flat),
        rows.map(({ items: _items, ...row }) => row),
      );
    }
    assert.throws(
      () =>
        encodeParquet(shape, rows.slice(0, 1), {
          'write.parquet.page-index-enabled': 'false',
          'write.parquet.encoding.column.id': 'delta-length-byte-array',
        }),
      /Invalid Parquet encoding write\.parquet\.encoding\.column\.id/,
    );
  },
);

function fixture({ unknownNaNs = false, breakOffset } = {}) {
  const blocks = new Map();
  const fields = new Map();
  let nextOffset = 1000n;
  const store = (object) => {
    const bytes = compactStruct(object);
    const at = nextOffset;
    nextOffset += BigInt(bytes.byteLength);
    blocks.set(Number(at), bytes);
    return [at, bytes.byteLength];
  };
  const chunk = (id, type, dataType, first, mins, maxes, nulls, nans) => {
    const name = schema.fields[id - 1].name;
    const start = BigInt(id * 100);
    const [offsetIndexOffset, offsetIndexLength] = store({
      field_1: first.map((row, i) => ({
        field_1: start + BigInt(i * 10),
        field_2: 10,
        field_3: BigInt(i === 0 && breakOffset === name ? 1 : row),
      })),
    });
    const [columnIndexOffset, columnIndexLength] = store({
      field_1: mins.map(() => false),
      field_2: mins.map((value) => encodeSingleValue(dataType, value)),
      field_3: maxes.map((value) => encodeSingleValue(dataType, value)),
      field_4: 0,
      field_5: nulls,
      ...(nans && { field_8: nans }),
    });
    fields.set(JSON.stringify([name]), {
      id,
      physicalType: type,
      floating: type === 'DOUBLE',
      bounds: (min, max) => [min, max],
    });
    return {
      offset_index_offset: offsetIndexOffset,
      offset_index_length: offsetIndexLength,
      column_index_offset: columnIndexOffset,
      column_index_length: columnIndexLength,
      meta_data: {
        type,
        path_in_schema: [name],
        num_values: 8n,
        data_page_offset: start,
        total_compressed_size: BigInt(first.length * 10),
      },
    };
  };
  const columns = [
    chunk(
      1,
      'INT32',
      'int',
      [0, 2, 4, 6],
      [1, 7, 7, 1],
      [1, 7, 7, 1],
      [0n, 0n, 1n, 0n],
    ),
    chunk(
      2,
      'DOUBLE',
      'double',
      [0, 3, 6],
      [2, 4, 2],
      [2, 4, 2],
      [0n, 2n, 0n],
      unknownNaNs ? undefined : [0n, 0n, 1n],
    ),
  ];
  return (where) =>
    selectParquetPages(
      {
        footerOffset: Number(nextOffset),
        read(start, end) {
          const bytes = blocks.get(start);
          assert.equal(bytes?.byteLength, end - start);
          return new Uint8Array(bytes);
        },
      },
      { columns, num_rows: 8n },
      fields,
      8,
      bindPredicate(schema, where).mightMatch,
    );
}

test(
  'Parquet page indexes combine unequal page boundaries with conservative null and NaN counts',
  async () => {
    const select = fixture();
    const nullMatches = await select({
      op: 'and',
      predicates: [
        { op: 'eq', column: 'a', value: 7 },
        { op: 'is-null', column: 'b' },
      ],
    });
    assert.deepEqual(nullMatches.ranges, [[3, 6]]);
    assert.deepEqual(
      Object.keys(nullMatches.locations).sort(), ['["a"]', '["b"]'],
    );
    assert.deepEqual((await select({ op: 'is-nan', column: 'b' })).ranges, [
      [6, 8],
    ]);
    assert.equal(
      await fixture({ unknownNaNs: true })({ op: 'is-nan', column: 'b' }),
      undefined,
    );
  },
);

test(
  'Parquet page reads discard malformed offset indexes before calling the decoder',
  async () => {
    const where = { op: 'eq', column: 'a', value: 7 };
    assert.equal(await fixture({ breakOffset: 'a' })(where), undefined);
    const selected = await fixture({ breakOffset: 'b' })(where);
    assert.deepEqual(selected.ranges, [[2, 6]]);
    assert.deepEqual(Object.keys(selected.locations), ['["a"]']);
    assert.ok(
      selected.rowGroup.columns.every(
        (chunk) => !Object.hasOwn(chunk, 'offset_index_offset'),
      ),
    );
  },
);

test(
  'new Parquet data files use page indexes for nested scalar filters in Iceberg v1–v3',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-native-page-index-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        {
          id: 2,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 3, name: 'score', type: 'int', required: false }],
          },
        },
        { id: 4, name: 'payload', type: 'binary', required: true },
        {
          id: 5,
          name: 'samples',
          required: true,
          type: {
            type: 'list',
            'element-id': 6,
            'element-required': true,
            element: 'int',
          },
        },
      ],
    };
    const rows = Array.from({ length: 256 }, (_, index) => ({
      id: BigInt(index),
      details: index >= 16 && index < 32 ? null : { score: index },
      payload: Buffer.alloc(4096, index),
      samples: [index, index + 1],
    }));
    const where = { op: 'eq', column: 'details.score', value: 147 };
    for (const formatVersion of [1, 2, 3]) {
      let table = await LocalTable.create(
        join(root, String(formatVersion)),
        schema,
        {
          formatVersion,
          properties: {
            'write.parquet.page-size-bytes': '64',
            'write.parquet.row-group-size-bytes': '4000000',
            'write.parquet.compression-codec': 'uncompressed',
            'write.parquet.stats-enabled.column.payload': 'false',
          },
        },
      );
      table = await table.append(rows);
      const [{ file }] = await table.planFiles();
      const bytes = await localFileIO.read(file.path);
      const { row_groups: groups } = parquetMetadata(bytes);
      assert.equal(groups.length, 1);
      const [, score, payload, repeated] = groups[0].columns;
      assert.ok(score.column_index_length > 0 && score.offset_index_length > 0);
      assert.equal(payload.column_index_length, undefined);
      assert.equal(repeated.column_index_length, undefined);
      assert.ok(
        payload.offset_index_length > 0 && repeated.offset_index_length > 0,
      );
      const view = new DataView(
        bytes.buffer,
        bytes.byteOffset + Number(payload.offset_index_offset),
        payload.offset_index_length,
      );
      const { page_locations: pages } = readOffsetIndex({ view, offset: 0 });
      const reads = [];
      const opened = await IcebergTable.fromMetadata(
        table.metadataLocation, traceFileRanges(localFileIO, file.path, reads),
      );
      const lineage = formatVersion === 3;
      const matched = await Array.fromAsync(
        opened.scan({ where, columns: ['id', 'payload'], lineage }),
      );
      assert.equal(matched.length, 1);
      const [selected] = matched;
      assert.deepEqual(
        { ...selected, payload: Buffer.from(selected.payload) },
        {
          id: 147n,
          payload: Buffer.alloc(4096, 147),
          ...(lineage && { _row_id: 147n, _last_updated_sequence_number: 1n }),
        },
      );
      const readPages = pages.filter((page) =>
        reads.some(
          ([start, end]) =>
            start <= page.offset &&
            end >= page.offset + BigInt(page.compressed_page_size),
        ),
      ).length;
      assert.ok(readPages > 0 && readPages < pages.length / 4);
      const columnBatches = await Array.fromAsync(
        opened.scanColumns({ where, columns: ['id', 'payload'], batchSize: 1 }),
      );
      assert.equal(columnBatches.length, 1);
      assert.deepEqual(columnBatches[0].columns.id, [147n]);
      assert.deepEqual(
        columnBatches[0].columns.payload.map((value) => Buffer.from(value)),
        [Buffer.alloc(4096, 147)],
      );

      const matches = [43, 147, 235];
      const bound = bindPredicate(schema, {
        op: 'in',
        column: 'details.score',
        values: matches,
      });
      let position = 0n;
      let skipped = 0n;
      let gaps = 0;
      const ids = [];
      const data = await openRangeFile(localFileIO, file.path, file.fileSize);
      for await (const batch of decodeParquetFileBatches(data, schema, {
        parquetPruning: {
          fieldIds: bound.fieldIds,
          mightMatch: (metrics) => bound.mightMatch(metrics),
          onSkip(count) {
            position += count;
            skipped += count;
            gaps++;
          },
        },
      })) {
        const columns = batch.readColumns?.();
        assert.ok(columns, 'Indexed page ranges should expose column batches');
        const values = columns.names.map(() => []);
        columns.appendTo(values, columns.rowCount);
        for (const id of values[0]) {
          assert.equal(id, position++);
          if (matches.includes(Number(id))) {
            ids.push(id);
          }
        }
      }
      assert.deepEqual(ids, matches.map(BigInt));
      assert.equal(position, BigInt(rows.length));
      assert.ok(skipped > 0n && gaps >= 2);
      assert.deepEqual(
        (
          await Array.fromAsync(
            opened.scan({
              where: { op: 'is-null', column: 'details.score' },
              columns: ['id'],
            }),
          )
        ).map((row) => row.id),
        rows.slice(16, 32).map((row) => row.id),
      );
    }
  },
);

test(
  'reuses indexed Parquet columns across projections and predicates for the same pages',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-cached-page-index-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const shape = {
      ...schema,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'amount', type: 'int', required: true },
        { id: 3, name: 'padding', type: 'binary', required: true },
      ],
    };
    const created = await LocalTable.create(root, shape, {
      formatVersion: 3,
      properties: {
        'write.parquet.page-row-limit': '8',
        'write.parquet.row-group-size-bytes': '1000000',
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
      },
    });
    const table = await created.append(
      Array.from({ length: 128 }, (_, index) => ({
        id: BigInt(index),
        amount: index * 10,
        padding: Buffer.alloc(512, index),
      })),
    );
    const [{ file }] = await table.planFiles();
    const { row_groups: groups } = parquetMetadata(
      await localFileIO.read(file.path),
    );
    assert.equal(groups.length, 1);
    const [id, amount] = groups[0].columns;
    assert.ok(id.column_index_length > 0 && id.offset_index_length > 0);
    const reads = [];
    const open = scanRangeOpeners.get(localFileIO);
    scanRangeOpeners.set(localFileIO, async (...args) => {
      const range = await open(...args);
      return {
        ...range,
        read(offset, length, signal) {
          reads.push([BigInt(offset), BigInt(offset) + BigInt(length)]);
          return range.read(offset, length, signal);
        },
      };
    });
    t.after(() => scanRangeOpeners.set(localFileIO, open));
    function readColumn({ meta_data: column }) {
      const from = column.dictionary_page_offset ?? column.data_page_offset;
      return reads.some(
        ([start, end]) =>
          start < from + column.total_compressed_size && end > from,
      );
    }
    const where = (value) => ({ op: 'eq', column: 'id', value });
    const scan = (value, columns) =>
      Array.fromAsync(table.scanColumns({ where: where(value), columns }));
    const rereadsIndexedPages = Boolean(process.versions.deno);

    await scan(10n, ['id']);
    reads.length = 0;
    assert.deepEqual(await scan(10n, ['id']), [
      { rowCount: 1, columns: { id: [10n] } },
    ]);
    assert.ok(readColumn(id));

    reads.length = 0;
    const batch = await scan(11n, ['id', 'amount']);
    assert.deepEqual(batch, [
      { rowCount: 1, columns: { id: [11n], amount: [110] } },
    ]);
    assert.equal(readColumn(id), rereadsIndexedPages);
    assert.ok(readColumn(amount));
    batch[0].columns.id[0] = -1n;

    reads.length = 0;
    assert.equal(await table.countRows({ where: where(10n) }), 1n);
    assert.deepEqual(await scan(10n, ['amount', 'id']), [
      { rowCount: 1, columns: { amount: [100], id: [10n] } },
    ]);
    assert.equal(readColumn(id), rereadsIndexedPages);
    assert.equal(readColumn(amount), rereadsIndexedPages);

    assert.deepEqual(await scan(110n, ['id']), [
      { rowCount: 1, columns: { id: [110n] } },
    ]);
    assert.ok(readColumn(id));
  },
);

test(
  'reads projected pages for sparse Parquet matches with inconclusive page bounds',
  { timeout: 30_000 },
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-selective-parquet-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'score', type: 'int', required: true },
        { id: 2, name: 'id', type: 'long', required: true },
        { id: 3, name: 'payload', type: 'binary', required: true },
      ],
    };
    const matching = new Set([19, 531, 700, 987]);
    const rows = Array.from({ length: 1024 }, (_, index) => ({
      score: (() => {
        if (matching.has(index)) {
          return 1;
        }
        if (index % 48 === 10) {
          return 2;
        }
        return (index % 2) * 4;
      })(),
      id: BigInt(index),
      payload: Buffer.alloc(1024, index % 251),
    }));
    for (const encryption of [undefined, fixtureEncryption]) {
      let table = await LocalTable.create(
        join(directory, String(!!encryption)),
        schema,
        {
          formatVersion: 3,
          properties: {
            'write.parquet.row-group-size-bytes': '4000000',
            'write.parquet.page-row-limit': '16',
            'write.parquet.compression-codec': 'uncompressed',
            'parquet.enable.dictionary': 'false',
            ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
          },
        },
      );
      table = await table.append(rows, { encryption });
      const [{ file }] = await table.planFiles({ encryption });
      const metadata = encryption
        ? (
            await openModularParquet(
              await openRangeFile(localFileIO, file.path, file.fileSize),
              file.keyMetadata,
              file.path,
            )
          ).metadata
        : parquetMetadata(await localFileIO.read(file.path));
      assert.equal(metadata.row_groups.length, 1);
      const [score, ids, payload] = metadata.row_groups[0].columns;
      assert.ok(
        score.column_index_length > 0 && payload.offset_index_length > 0,
      );
      table = await table.deletePositions(
        [{ path: file.path, position: 531n }],
        { encryption },
      );
      let corrupt = false;
      let rejectRange;
      let pausedRange;
      let rejected = 0;
      const reads = [];
      const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
        ...localFileIO,
        async readRange(path, offset, length, expectedSize, signal) {
          if (
            path === file.path &&
            pausedRange &&
            offset === pausedRange.offset &&
            length === pausedRange.length
          ) {
            assert.ok(signal);
            signal.throwIfAborted();
            const entered = pausedRange.entered;
            return new Promise((_, reject) => {
              signal.addEventListener('abort', () => reject(signal.reason), {
                once: true,
              });
              entered.resolve();
            });
          }
          const bytes = await localFileIO.readRange(
            path,
            offset,
            length,
            expectedSize,
            signal,
          );
          if (path !== file.path) {
            return bytes;
          }
          reads.push([offset, length]);
          if (
            rejectRange &&
            offset === rejectRange[0] &&
            length === rejectRange[1]
          ) {
            rejected++;
            return bytes.subarray(0, -1);
          }
          const index = payload.offset_index_offset;
          const indexEnd = index + BigInt(payload.offset_index_length);
          const end = offset + BigInt(length);
          if (!corrupt || offset >= indexEnd || end <= index) {
            return bytes;
          }
          return Buffer.from(bytes).fill(
            0,
            Number(index > offset ? index - offset : 0n),
            Number(indexEnd < end ? indexEnd - offset : BigInt(length)),
          );
        },
      });
      const where = { op: 'eq', column: 'score', value: 1 };
      const options = {
        encryption,
        where,
        columns: ['id', 'payload'],
        batchSize: 2,
        rowGroupConcurrency: 2,
      };
      const expected = [19n, 700n, 987n];
      const result = await Array.fromAsync(
        opened.scan({ ...options, lineage: true }),
      );
      assert.deepEqual(
        result.map((row) => row.id),
        expected,
      );
      assert.deepEqual(
        result.map((row) => row._row_id),
        expected,
      );
      assert.deepEqual(
        result.map((row) => Buffer.from(row.payload)),
        expected.map((id) => rows[Number(id)].payload),
      );
      const bytesRead = () =>
        reads.reduce((total, [, length]) => total + BigInt(length), 0n);
      assert.ok(
        bytesRead() < file.fileSize / 3n,
        `Read ${bytesRead()} of ${file.fileSize} bytes`,
      );
      const idStart = ids.meta_data.data_page_offset;
      const idEnd = idStart + ids.meta_data.total_compressed_size;
      const idReads = () =>
        reads.filter(
          ([offset, length]) =>
            offset < idEnd && offset + BigInt(length) > idStart,
        );
      const merged = idReads();
      assert.equal(
        merged.length,
        1,
        'Sparse ID pages should share one range request',
      );
      rejectRange = merged[0];
      reads.length = 0;
      assert.deepEqual(
        (await Array.fromAsync(opened.scanColumns(options))).flatMap(
          (batch) => batch.columns.id,
        ),
        expected,
      );
      assert.equal(rejected, 1);
      assert.ok(idReads().length > 1);
      assert.ok(bytesRead() < file.fileSize / 3n);
      rejectRange = undefined;

      for (const broken of [false, true]) {
        corrupt = broken;
        reads.length = 0;
        const batches = await Array.fromAsync(
          opened.scanColumns({
            ...options,
            where: { op: 'in', column: 'score', values: [1, 3] },
          }),
        );
        assert.deepEqual(
          batches.flatMap((batch) => batch.columns.id),
          expected,
        );
        assert.deepEqual(
          batches.flatMap((batch) =>
            batch.columns.payload.map((value) => Buffer.from(value)),
          ),
          expected.map((id) => rows[Number(id)].payload),
        );
        assert.ok(
          broken
            ? bytesRead() > file.fileSize / 2n
            : bytesRead() < file.fileSize / 3n,
        );
      }
      corrupt = false;
      reads.length = 0;
      assert.deepEqual(
        await Array.fromAsync(
          opened.scanColumns({ ...options, where: { ...where, value: 3 } }),
        ),
        [],
      );
      assert.ok(bytesRead() < file.fileSize / 10n);
      reads.length = 0;
      const fragmented = await Array.fromAsync(
        opened.scanColumns({ ...options, where: { ...where, value: 2 } }),
      );
      assert.deepEqual(
        fragmented.flatMap((batch) => batch.columns.id),
        rows.filter((row) => row.score === 2).map((row) => row.id),
      );
      assert.ok(bytesRead() > file.fileSize / 2n);
      reads.length = 0;
      const dense = await Array.fromAsync(
        opened.scanColumns({
          ...options,
          where: { op: 'in', column: 'score', values: [0, 1] },
        }),
      );
      assert.deepEqual(
        dense.flatMap((batch) => batch.columns.id),
        rows
          .filter(
            (row) => (row.score === 0 || row.score === 1) && row.id !== 531n,
          )
          .map((row) => row.id),
      );
      const key = score.meta_data;
      assert.equal(
        reads.filter(
          ([offset, length]) =>
            offset <= key.data_page_offset &&
            offset + BigInt(length) >=
              key.data_page_offset + key.total_compressed_size,
        ).length,
        1,
      );

      const [offset, length] = merged[0];
      pausedRange = { offset, length, entered: Promise.withResolvers() };
      const controller = new AbortController();
      const reason = new Error('Stopped reading a merged Parquet range');
      const cancelled = assert.rejects(
        Array.fromAsync(
          opened.scanColumns({ ...options, signal: controller.signal }),
        ),
        (error) => error === reason,
      );
      await pausedRange.entered.promise;
      controller.abort(reason);
      await cancelled;
      pausedRange = undefined;
      assert.deepEqual(
        (await Array.fromAsync(opened.scanColumns(options))).flatMap(
          (batch) => batch.columns.id,
        ),
        expected,
      );
    }
  },
);

test(
  'Parquet writer retains offsets when page bounds are disabled or cannot be shortened',
  () => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'binary', type: 'binary', required: true },
        { id: 3, name: 'floating', type: 'double', required: true },
      ],
    };
    const rows = Array.from({ length: 64 }, (_, index) => ({
      id: BigInt(index),
      binary: Buffer.alloc(512, 255),
      floating: NaN,
    }));
    const props = {
      'write.parquet.page-size-bytes': '32',
      'write.parquet.page-row-limit': '16',
      'parquet.enable.dictionary': 'false',
      'write.parquet.compression-codec': 'uncompressed',
    };
    const [id, binary, floating] = parquetMetadata(
      encodeParquet(schema, rows, props),
    ).row_groups[0].columns;
    assert.ok(id.column_index_length > 0);
    assert.equal(binary.column_index_length, undefined);
    assert.equal(floating.column_index_length, undefined);
    assert.ok(
      binary.offset_index_length > 0 && floating.offset_index_length > 0,
    );
    const groups = (properties, deleteFile) =>
      parquetMetadata(encodeParquet(schema, rows, properties, deleteFile))
        .row_groups;
    for (const [group] of [
      groups({ ...props, 'write.parquet.page-index-enabled': 'FALSE' }, false),
      groups(props, true),
    ]) {
      assert.ok(
        group.columns.every(
          (column) =>
            column.offset_index_length > 0 &&
            column.column_index_length === undefined,
        ),
      );
    }
    const [single] = parquetMetadata(
      encodeParquet(schema, rows.slice(0, 1), props),
    ).row_groups;
    assert.ok(
      single.columns.every(
        (column) => column.column_index_length === undefined,
      ),
    );
  },
);

function firstPageRows(bytes, column) {
  return pageLocations(bytes, column).map((page) =>
    Number(page.first_row_index),
  );
}

function pageLocations(bytes, column) {
  const view = new DataView(
    bytes.buffer,
    bytes.byteOffset + Number(column.offset_index_offset),
    column.offset_index_length,
  );
  return readOffsetIndex({ view, offset: 0 }).page_locations;
}

test(
  'projects Parquet columns with different page boundaries across row groups',
  async () => {
    const stored = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'payload', type: 'string', required: false },
      ],
    };
    const rows = Array.from({ length: 128 }, (_, index) => ({
      id: 9_007_199_254_740_993n + BigInt(index),
      payload: index % 7 === 0 ? null : 'x'.repeat((index % 11) + 1),
    }));
    const bytes = encodeParquet(stored, rows, {
      'write.parquet.row-group-size-bytes': '500',
      'write.parquet.page-size-bytes': '20',
      'write.parquet.page-row-limit': '13',
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    });
    const groups = parquetMetadata(bytes).row_groups;
    assert.ok(groups.length > 1);
    assert.ok(
      groups.some(
        ({ columns: [id, payload] }) =>
          id.offset_index_length &&
          payload.offset_index_length &&
          firstPageRows(bytes, id).join() !==
            firstPageRows(bytes, payload).join(),
      ),
    );
    const requested = {
      ...stored,
      fields: [
        { ...stored.fields[1], name: 'text' },
        stored.fields[0],
        {
          id: 3,
          name: 'units',
          type: 'int',
          required: true,
          'initial-default': 5,
        },
      ],
    };
    const expected = rows.map(({ id, payload }) => ({
      text: payload,
      id,
      units: 5,
    }));
    const buffer = Buffer.from(bytes);
    const file = {
      size: buffer.length,
      async read(offset, length) {
        return buffer.subarray(offset, offset + length);
      },
    };
    const buffered = await decodeParquet(bytes, requested);
    const streamed = await Array.fromAsync(decodeParquetFile(file, requested));
    assert.deepEqual(buffered, expected);
    assert.deepEqual(streamed, expected);
    assert.deepEqual(Object.keys(buffered[0]), ['text', 'id', 'units']);
    assert.deepEqual(Object.keys(streamed[0]), ['text', 'id', 'units']);
  },
);

test(
  'row batches cross uneven Parquet pages with filters, deletes, and projection order',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-row-spans-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const columns = ['payload', 'id', 'units', 'score', '__proto__'];
    const definition = {
      ...schema,
      fields: columns.map((name, index) => ({
        name,
        id: index + 1,
        required: true,
        type: index === 0 || index === 4 ? 'string' : 'int',
      })),
    };
    const rows = Array.from({ length: 128 }, (_, id) => ({
      payload: 'a'.repeat((id % 11) + 1),
      id,
      units: id * 2,
      score: id % 7,
      ['__proto__']: 'label-' + id,
    }));
    let table = await LocalTable.create(directory, definition, {
      formatVersion: 2,
      properties: {
        'write.parquet.page-size-bytes': '48',
        'write.parquet.page-row-limit': '13',
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
      },
    });
    table = await table.append(rows);
    const [{ file }] = await table.planFiles();
    const bytes = await localFileIO.read(file.path);
    const [
      {
        columns: [text, id],
      },
    ] = parquetMetadata(bytes).row_groups;
    assert.notDeepEqual(firstPageRows(bytes, text), firstPageRows(bytes, id));
    table = await table.deletePositions([
      { path: file.path, position: 43n },
      { path: file.path, position: 47n },
    ]);

    const projected = ['score', '__proto__', 'payload', 'id'];
    const batches = await Array.fromAsync(
      table.scanRowBatches({
        columns: projected,
        where: { op: 'gte', column: 'id', value: 39 },
        batchSize: 7,
        limit: 17,
      }),
    );
    const expected = rows
      .filter(({ id }) => id >= 39 && id !== 43 && id !== 47)
      .slice(0, 17)
      .map((row) =>
        Object.fromEntries(projected.map((name) => [name, row[name]])),
      );
    assert.deepEqual(
      batches.map((batch) => batch.length),
      [7, 7, 3],
    );
    assert.deepEqual(batches.flat(), expected);
    assert.deepEqual(Object.keys(batches[0][0]), projected);
    assert.equal(Object.getPrototypeOf(batches[0][0]), Object.prototype);
    const scanned = await Array.fromAsync(
      table.scan({ columns: projected.slice(0, 3), limit: 50 }),
    );
    assert.deepEqual(
      scanned,
      rows
        .filter(({ id }) => id !== 43 && id !== 47)
        .slice(0, 50)
        .map((row) =>
          Object.fromEntries(
            projected.slice(0, 3).map((name) => [name, row[name]]),
          ),
        ),
    );
    const wide = [...projected, 'units'];
    const wideRows = await Array.fromAsync(
      table.scan({ columns: wide, limit: 2 }),
    );
    assert.deepEqual(
      wideRows,
      rows
        .slice(0, 2)
        .map((row) =>
          Object.fromEntries(wide.map((name) => [name, row[name]])),
        ),
    );
    assert.deepEqual(Object.keys(wideRows[0]), wide);

    const pair = ['__proto__', 'id'];
    const pairRows = rows
      .filter(({ id }) => id !== 43 && id !== 47)
      .map((row) => ({ ['__proto__']: row.__proto__, id: row.id }));
    const pairBatches = await Array.fromAsync(
      table.scanRowBatches({ columns: pair, batchSize: 7 }),
    );
    assert.deepEqual(pairBatches.flat(), pairRows);
    assert.deepEqual(Object.keys(pairBatches[0][0]), pair);
    pairBatches[0][0].__proto__ = 'changed';
    assert.deepEqual(
      await Array.fromAsync(table.scan({ columns: pair })),
      pairRows,
    );
  },
);

test('reads a small Parquet file with a single storage range', async () => {
  const rows = [
    { a: 1, b: null },
    { a: null, b: 2 },
  ];
  const bytes = Buffer.from(encodeParquet(schema, rows));
  assert.ok(bytes.length <= 4096);
  const requests = [];
  const file = {
    size: bytes.length,
    async read(offset, length) {
      requests.push([offset, length]);
      return bytes.subarray(offset, offset + length);
    },
  };
  assert.deepEqual(
    await Array.fromAsync(decodeParquetFile(file, schema)),
    rows,
  );
  assert.deepEqual(requests, [[0, bytes.length]]);
});

test(
  'prunes Parquet files and pages using defaults for physically missing fields',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-parquet-defaults-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const profile = {
      id: 2,
      name: 'profile',
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 3, name: 'age', type: 'int', required: true }],
      },
    };
    const stored = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        profile,
        { id: 4, name: 'payload', type: 'binary', required: true },
      ],
    };
    const level = {
      id: 6,
      name: 'level',
      type: 'int',
      required: true,
      'initial-default': 7,
      'write-default': 7,
    };
    const evolved = {
      ...stored,
      fields: [
        stored.fields[0],
        {
          ...profile,
          type: { ...profile.type, fields: [...profile.type.fields, level] },
        },
        stored.fields[2],
        {
          id: 5,
          name: 'status',
          type: 'string',
          required: true,
          'initial-default': 'legacy',
          'write-default': 'current',
        },
        {
          id: 7,
          name: 'extra',
          required: false,
          'initial-default': null,
          'write-default': null,
          type: {
            type: 'struct',
            fields: [
              {
                id: 8,
                name: 'tag',
                type: 'string',
                required: true,
                'initial-default': 'tag',
                'write-default': 'tag',
              },
            ],
          },
        },
      ],
    };
    const input = Array.from({ length: 2048 }, (_, id) => ({
      id: BigInt(id),
      profile: id % 3 === 0 ? null : { age: id % 100 },
      payload: Buffer.alloc(1024, id % 251),
    }));
    for (const encryption of [undefined, fixtureEncryption]) {
      let table = await LocalTable.create(
        join(dir, String(!!encryption)),
        stored,
        {
          formatVersion: 3,
          properties: {
            'write.parquet.row-group-size-bytes': '3500000',
            'write.parquet.page-row-limit': '32',
            'write.parquet.compression-codec': 'uncompressed',
            'parquet.enable.dictionary': 'false',
            ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
          },
        },
      );
      table = await table.append(input, { encryption });
      const [{ file }] = await table.planFiles({ encryption });
      table = await table.updateSchema(evolved);
      table = await table.deletePositions([{ path: file.path, position: 0n }], {
        encryption,
      });
      let dataBytes = 0n;
      const io = {
        ...localFileIO,
        readRange(path, offset, length, ...rest) {
          if (path === file.path) {
            dataBytes += BigInt(length);
          }
          return localFileIO.readRange(path, offset, length, ...rest);
        },
      };
      const opened = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      const current = { op: 'eq', column: 'status', value: 'current' };
      const options = {
        encryption,
        columns: ['id', 'payload'],
        fileConcurrency: 2,
        rowGroupConcurrency: 2,
      };
      for (const where of [
        current,
        { op: 'eq', column: ['profile', 'level'], value: 8 },
        { op: 'eq', column: ['extra', 'tag'], value: 'tag' },
      ]) {
        dataBytes = 0n;
        assert.deepEqual(
          await Array.fromAsync(opened.scan({ ...options, where })),
          [],
        );
        assert.ok(
          dataBytes < file.fileSize / 16n,
          'A false default predicate should read only the file metadata',
        );
      }
      const byId = { op: 'eq', column: 'id', value: 257n };
      const either = { op: 'or', predicates: [current, byId] };
      dataBytes = 0n;
      const selected = await Array.fromAsync(
        opened.scan({ ...options, where: either, lineage: true }),
      );
      assert.deepEqual(
        selected.map(({ id, _row_id: rowId }) => [id, rowId]),
        [[257n, 257n]],
      );
      assert.deepEqual(Buffer.from(selected[0].payload), input[257].payload);
      assert.ok(
        dataBytes < file.fileSize / 4n,
        'A false default disjunct should allow pruning by the other predicate',
      );

      const nullLevel = { op: 'is-null', column: ['profile', 'level'] };
      const missing = BigInt(
        input.filter((row) => row.profile === null).length - 1,
      );
      assert.equal(
        await opened.countRows({ encryption, where: nullLevel }),
        missing,
      );
      assert.equal(
        await opened.countRows({
          encryption,
          where: { op: 'neq', column: ['profile', 'level'], value: 7 },
        }),
        missing,
      );
      assert.equal(
        await opened.countRows({
          encryption,
          where: { ...current, value: 'legacy' },
        }),
        2047n,
      );
      assert.equal(
        await opened.countRows({
          encryption,
          where: { op: 'is-null', column: ['extra', 'tag'] },
        }),
        2047n,
      );

      table = await table.append(
        [{ id: 2048n, profile: { age: 34 }, payload: Buffer.alloc(1024) }],
        { encryption },
      );
      const mixed = await IcebergTable.fromMetadata(table.metadataLocation, io);
      dataBytes = 0n;
      assert.deepEqual(
        await Array.fromAsync(
          mixed.scan({ encryption, columns: ['id', 'status'], where: current }),
        ),
        [{ id: 2048n, status: 'current' }],
      );
      assert.ok(dataBytes < file.fileSize / 16n);
    }
  },
);

test(
  'reuses the Parquet footer window for projected chunks and overlapping reads',
  async () => {
    const stored = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'payload', type: 'string', required: true },
        { id: 2, name: 'id', type: 'int', required: true },
      ],
    };
    const rows = Array.from({ length: 64 }, (_, id) => ({
      payload: id + 'x'.repeat(1200),
      id,
    }));
    const bytes = Buffer.from(
      encodeParquet(stored, rows, {
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
      }),
    );
    const tail = bytes.length - 4096;
    assert.ok(tail > 4);
    const requests = [];
    const file = {
      size: bytes.length,
      async read(offset, length) {
        requests.push([offset, length]);
        return bytes.subarray(offset, offset + length);
      },
    };
    const projection = { ...stored, fields: [stored.fields[1]] };
    assert.deepEqual(
      await Array.fromAsync(decodeParquetFile(file, projection)),
      rows.map(({ id }) => ({ id })),
    );
    assert.deepEqual(requests, [
      [0, 4],
      [tail, 4096],
    ]);
    requests.length = 0;
    assert.deepEqual(
      await Array.fromAsync(decodeParquetFile(file, stored)),
      rows,
    );
    assert.deepEqual(requests, [
      [0, 4],
      [tail, 4096],
      [4, tail - 4],
    ]);
  },
);

test(
  'keeps large Parquet footer bounds without retaining their original buffer',
  async () => {
    const input = Buffer.from(
      encodeParquet(schema, [
        { a: -3, b: 1.25 },
        { a: 4, b: 2.5 },
      ]),
    );
    const start = input.length - 8 - input.readUInt32LE(input.length - 8);
    const { wire } = parseParquetFooter(input.subarray(start, -8));
    wire.field_37 = Buffer.alloc(2 * 1024 * 1024, 17);
    const footer = compactStruct(wire);
    const trailer = Buffer.alloc(8);
    trailer.writeUInt32LE(footer.length);
    trailer.write('PAR1', 4);
    const bytes = Buffer.concat([input.subarray(0, start), footer, trailer]);
    const full = parseParquetFooter(footer);
    const requests = [];
    const scan = await readParquetFooter({
      size: bytes.length,
      async read(offset, length) {
        requests.push([offset, length]);
        const range = bytes.subarray(offset, offset + length);
        if (length === 4096) {
          const slice = Buffer.alloc(64 * 1024).subarray(0, length);
          slice.set(range);
          return slice;
        }
        return Buffer.from(range);
      },
    });
    assert.equal(
      full.metadata.row_groups[0].columns[0].meta_data.statistics.min_value,
      -3,
    );
    assert.deepEqual(scan.statistics, full.statistics);
    const bounds = scan.statistics.groups[0][0];
    assert.ok(bounds.minValue.buffer.byteLength < footer.length / 4);
    assert.strictEqual(bounds.minValue.buffer, bounds.maxValue.buffer);
    const suffix = bytes.length - 4096;
    assert.deepEqual(requests, [
      [0, 4],
      [suffix, 4096],
      [start, suffix - start],
    ]);
    const cache = new ParquetScanCache();
    cache.rememberFooter('large-footer', scan);
    const cached = cache.get('large-footer');
    assert.equal(cached?.kind, 'footer');
    assert.equal(scan.suffix.buffer.byteLength, scan.suffix.byteLength);
    assert.ok(cached.bytes < 32 * 1024);
    const largeValue = {
      key: 'application-record-layout',
      value: 'x'.repeat(17 * 1024 * 1024),
    };
    cache.rememberFooter('oversized-metadata', {
      ...scan,
      metadata: { ...scan.metadata, key_value_metadata: [largeValue] },
    });
    assert.equal(cache.get('oversized-metadata'), undefined);
    assert.equal(cache.get('large-footer'), cached);
  },
);

test(
  'reuses captured small Parquet files and keeps only the footer of larger captures',
  async () => {
    const stored = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'payload', type: 'string', required: true }],
    };
    const options = {
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    };
    for (const size of [20, 8000]) {
      const bytes = Buffer.from(
        encodeParquet(stored, [{ payload: 'z'.repeat(size) }], options),
      );
      const ranges = {
        size: bytes.length,
        async read(offset, length) {
          return Buffer.from(bytes.subarray(offset, offset + length));
        },
      };
      const expected = await readParquetFooter(ranges);
      const captured = await readParquetFooter(
        {
          ...ranges,
          read() {
            assert.fail('Unexpected range read');
          },
        },
        bytes,
      );
      assert.deepEqual(captured.metadata, expected.metadata);
      assert.deepEqual(captured.statistics, expected.statistics);
      assert.equal(captured.start, expected.start);
      if (bytes.length <= 4096) {
        assert.equal(captured.suffixOffset, 0);
        assert.equal(captured.suffix, bytes);
      } else {
        assert.equal(captured.suffixOffset, captured.start);
        assert.equal(
          captured.suffix.buffer.byteLength,
          bytes.length - captured.start,
        );
        assert.deepEqual(captured.suffix, bytes.subarray(captured.start));
      }
    }
  },
);

test(
  'reuses validated Parquet dictionary bytes and retries an invalid pruning read',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-reuse-dictionary-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const stored = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'word', type: 'string', required: true },
        { id: 2, name: 'payload', type: 'string', required: true },
      ],
    };
    const words = ['alpha', 'delta', 'zeta'];
    const rows = Array.from({ length: 400 }, (_, id) => ({
      word: words[id % words.length],
      payload: id + 'x'.repeat(48),
    }));
    let table = await LocalTable.create(root, stored, {
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'write.parquet.page-index-enabled': 'false',
      },
    });
    table = await table.append(rows);
    const [{ file }] = await table.planFiles();
    const bytes = await localFileIO.read(file.path);
    const [
      {
        columns: [{ meta_data: column }],
      },
    ] = parquetMetadata(bytes).row_groups;
    assert.ok(column.dictionary_page_offset !== undefined);
    const offset = column.dictionary_page_offset;
    const size = Number(column.data_page_offset - offset);
    assert.ok(offset + BigInt(size) < BigInt(bytes.length - 4096));
    assert.ok(
      column.encoding_stats.some(
        (entry) => entry.encoding === 'RLE_DICTIONARY',
      ),
    );

    const reads = [];
    let corruptProbe = false;
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      async readRange(path, start, length) {
        if (path === file.path) {
          reads.push([start, length]);
          if (corruptProbe && start === offset && length === size) {
            return Buffer.alloc(length);
          }
        }
        return localFileIO.readRange(path, start, length);
      },
    });
    const where = { op: 'eq', column: 'word', value: 'delta' };
    const expected = rows.filter((row) => row.word === 'delta');
    const overlapsDictionary = () =>
      reads.filter(
        ([start, length]) =>
          start < offset + BigInt(size) && start + BigInt(length) > offset,
      );
    assert.deepEqual(await Array.fromAsync(opened.scan({ where })), expected);
    assert.deepEqual(overlapsDictionary(), [[offset, size]]);
    reads.length = 0;
    corruptProbe = true;
    assert.deepEqual(await Array.fromAsync(opened.scan({ where })), expected);
    const [probe, retry] = overlapsDictionary();
    assert.deepEqual(probe, [offset, size]);
    assert.ok(retry && retry[1] > size);
  },
);

test(
  'overlaps Parquet footer and page-index requests with bounded concurrency',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-index-overlap-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const fields = Array.from({ length: 12 }, (_, i) => ({
      id: i + 1,
      name: 'value_' + i,
      type: 'int',
      required: true,
    }));
    const rows = Array.from({ length: 256 }, (_, row) =>
      Object.fromEntries(fields.map(({ name }, i) => [name, row + i])),
    );
    let table = await LocalTable.create(
      root,
      { type: 'struct', 'schema-id': 0, fields },
      {
        properties: {
          'write.parquet.page-size-bytes': '32',
          'write.parquet.compression-codec': 'uncompressed',
          'parquet.enable.dictionary': 'false',
        },
      },
    );
    table = await table.append(rows);
    const [{ file }] = await table.planFiles();
    const bytes = await localFileIO.read(file.path);
    assert.ok(bytes.length > 4096);
    const { row_groups: groups } = parquetMetadata(bytes);
    assert.equal(groups.length, 1);
    const ranges = groups[0].columns.flatMap((column) => [
      [column.offset_index_offset, column.offset_index_length],
      [column.column_index_offset, column.column_index_length],
    ]);
    const indexOffsets = new Set(ranges.map(([offset]) => offset));
    const atStart = new Set([0n, BigInt(bytes.length - 4096)]);
    let metadata = 0,
      maxMetadata = 0,
      indexes = 0,
      maxIndexes = 0;
    let combined = false;
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      async readRange(path, offset, length) {
        if (path !== file.path) {
          return localFileIO.readRange(path, offset, length);
        }
        const isMetadata =
          atStart.has(offset) && (length === 4 || length === 4096);
        const isIndex = indexOffsets.has(offset);
        if (isMetadata) {
          maxMetadata = Math.max(maxMetadata, ++metadata);
        }
        if (isIndex) {
          maxIndexes = Math.max(maxIndexes, ++indexes);
          if (
            ranges.filter(
              ([start, size]) =>
                start >= offset &&
                start + BigInt(size) <= offset + BigInt(length),
            ).length > 1
          ) {
            combined = true;
          }
        }
        try {
          await nextTick();
          return await localFileIO.readRange(path, offset, length);
        } finally {
          if (isMetadata) {
            metadata--;
          }
          if (isIndex) {
            indexes--;
          }
        }
      },
    });
    const where = {
      op: 'and',
      predicates: fields.slice(0, 6).map(({ name }, index) => ({
        op: 'eq',
        column: name,
        value: 97 + index,
      })),
    };
    assert.deepEqual(await Array.fromAsync(opened.scan({ where })), [rows[97]]);
    assert.equal(maxMetadata, 2);
    assert.ok(maxIndexes > 0 && maxIndexes <= 4);
    assert.ok(combined);
  },
);

test(
  'combines adjacent Parquet index reads and isolates short or damaged ranges',
  async () => {
    const fields = Array.from({ length: 12 }, (_, i) => ({
      id: i + 1,
      name: 'c' + i,
      type: 'int',
      required: true,
    }));
    const schema = { type: 'struct', 'schema-id': 0, fields };
    const input = Array.from({ length: 128 }, (_, row) =>
      Object.fromEntries(fields.map(({ name }, i) => [name, row + i])),
    );
    const bytes = encodeParquet(schema, input, {
      'write.parquet.page-row-limit': '8',
      'parquet.enable.dictionary': 'false',
    });
    const {
      row_groups: [group],
      metadata_length: length,
    } = parquetMetadata(bytes);
    const offsets = group.columns.map((column) => [
      Number(column.offset_index_offset),
      Number(column.offset_index_offset) + column.offset_index_length,
    ]);
    for (let i = 1; i < offsets.length; i++) {
      assert.equal(offsets[i - 1][1], offsets[i][0]);
    }
    const predicate = bindPredicate(schema, {
      op: 'eq',
      column: 'c0',
      value: 97,
    });
    const pageFields = new Map([
      [
        JSON.stringify(['c0']),
        {
          id: 1,
          physicalType: 'INT32',
          floating: false,
          bounds: (min, max) => [min, max],
        },
      ],
    ]);
    const selected = new Set(
      fields
        .filter((field) => field.name !== 'c3')
        .map((field) => JSON.stringify([field.name])),
    );
    const span = [offsets[4][0], offsets.at(-1)[1]];
    const expected = [
      offsets[0],
      [
        Number(group.columns[0].column_index_offset),
        Number(group.columns[0].column_index_offset) +
          group.columns[0].column_index_length,
      ],
      [offsets[1][0], offsets[2][1]],
      span,
    ];
    for (const failure of ['none', 'short', 'corrupt']) {
      const reads = [];
      const indexes = new Map();
      let active = 0;
      let maxActive = 0;
      const source = {
        footerOffset: bytes.length - length - 8,
        cached: {
          get: (start, end) => indexes.get(`${start}/${end}`),
          remember: (start, end, index) =>
            indexes.set(`${start}/${end}`, index),
        },
        async read(start, end) {
          reads.push([start, end]);
          maxActive = Math.max(maxActive, ++active);
          try {
            await nextTick();
            const range = bytes.subarray(start, end);
            if (start !== span[0] || end !== span[1]) {
              return range;
            }
            if (failure === 'short') {
              return range.subarray(0, -1);
            }
            if (failure === 'corrupt') {
              const copy = Uint8Array.from(range);
              copy[offsets[6][0] - start] = 0;
              return copy;
            }
            return range;
          } finally {
            active--;
          }
        },
      };
      const plan = () =>
        selectParquetPages(
          source,
          group,
          pageFields,
          input.length,
          predicate.mightMatch,
          selected,
        );
      const result = await plan();
      assert.deepEqual(result.ranges, [[96, 104]]);
      const available = fields
        .map(({ name }) => name)
        .filter(
          (name) => name !== 'c3' && (failure !== 'corrupt' || name !== 'c6'),
        );
      assert.deepEqual(
        Object.keys(result.locations),
        available.map((name) => JSON.stringify([name])),
      );
      assert.deepEqual(
        reads,
        failure === 'short' ? [...expected, ...offsets.slice(4)] : expected,
      );
      assert.equal(maxActive, failure === 'short' ? 4 : 2);
      reads.length = 0;
      const repeated = await plan();
      if (failure === 'corrupt') {
        assert.deepEqual(repeated.ranges, result.ranges);
        assert.deepEqual(
          Object.keys(repeated.locations),
          fields.filter(({ name }) => name !== 'c3')
            .map(({ name }) => JSON.stringify([name])),
        );
        assert.deepEqual(reads, [offsets[6]]);
      } else {
        assert.deepEqual(repeated, result);
        assert.deepEqual(reads, []);
      }
    }
  },
);

test(
  'falls back before reading indexes for a projection outside the row group',
  async () => {
    const shape = {
      ...schema,
      fields: [{ ...schema.fields[0], required: true }],
    };
    const rows = Array.from({ length: 32 }, (_, a) => ({ a }));
    const bytes = encodeParquet(shape, rows, {
      'write.parquet.page-row-limit': '8',
    });
    const {
      row_groups: [group],
      metadata_length: length,
    } = parquetMetadata(bytes);
    assert.ok(group.columns[0].offset_index_offset);
    let reads = 0;
    const source = {
      footerOffset: bytes.length - length - 8,
      read(start, end) {
        reads++;
        return bytes.subarray(start, end);
      },
    };
    const fields = new Set([JSON.stringify(['a'])]);
    for (const ranges of [[[-1, 4]], [[28, 33]], [[9, 2]]]) {
      assert.equal(
        await planParquetProjectionPages(
          source,
          group,
          fields,
          ranges,
          rows.length,
        ),
        undefined,
      );
    }
    assert.equal(reads, 0);
  },
);

function rewriteFooter(bytes, update) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const start = bytes.length - 8 - view.getUint32(bytes.length - 8, true);
  const metadata = readCompactStruct({ view, offset: start });
  update(metadata);
  const footer = compactStruct(metadata);
  const suffix = Buffer.alloc(8);
  suffix.writeUInt32LE(footer.length);
  suffix.write('PAR1', 4);
  return Buffer.concat([bytes.subarray(0, start), footer, suffix]);
}

test('ignores bounds for an unrecognized Parquet logical type', async () => {
  const shape = { ...schema, fields: [schema.fields[0]] };
  const rows = [{ a: 7 }, { a: 8 }];
  const bytes = Buffer.from(encodeParquet(shape, rows, {
    'write.parquet.page-row-limit': '1',
  }));
  const [column] = parquetMetadata(bytes).row_groups[0].columns;
  const start = Number(column.column_index_offset);
  const length = column.column_index_length;
  assert.ok(start > 0 && length > 0);
  const index = readCompactStruct({
    view: new DataView(bytes.buffer, bytes.byteOffset + start, length),
    offset: 0,
  });
  assert.equal(index.field_2.length, rows.length);
  const low = Uint8Array.of(0, 0, 0, 0);
  const high = Uint8Array.of(2, 0, 0, 0);
  index.field_2 = [low, low];
  index.field_3 = [high, high];
  const encoded = compactStruct(index);
  assert.equal(encoded.length, length);
  bytes.set(encoded, start);

  const predicate = bindPredicate(shape, {
    op: 'eq', column: 'a', value: 7,
  });
  for (const order of [true, false]) {
    const file = rewriteFooter(bytes, (footer) => {
      footer.field_2[1].field_10 = { field_99: {} };
      const stats = footer.field_4[0].field_1[0].field_3.field_12;
      stats.field_1 = stats.field_5 = high;
      stats.field_2 = stats.field_6 = low;
      if (!order) {
        delete footer.field_7;
      }
    });
    assert.deepEqual(await decodeParquet(file, shape), rows);
    const [{ meta_data: metadata }] = parquetMetadata(file).row_groups[0]
      .columns;
    assert.equal(metadata.statistics.min_value, undefined);
    let skipped = 0n;
    assert.deepEqual(await decodeParquet(file, shape, {
      parquetPruning: {
        fieldIds: predicate.fieldIds,
        mightMatch: predicate.mightMatch,
        onSkip(count) { skipped += count; },
      },
    }), rows);
    assert.equal(skipped, 0n);
  }
});

test('rejects duplicate Parquet field IDs across structs', async () => {
  const shape = {
    ...schema,
    fields: [
      {
        id: 1, name: 'a', required: true,
        type: { type: 'struct', fields: [
          { id: 2, name: 'x', type: 'int', required: false },
        ] },
      },
      {
        id: 3, name: 'b', required: true,
        type: { type: 'struct', fields: [
          { id: 4, name: 'y', type: 'int', required: false },
        ] },
      },
    ],
  };
  const bytes = rewriteFooter(
    encodeParquet(shape, [{ a: { x: 7 }, b: { y: 8 } }]),
    (footer) => {
      footer.field_2.find((field) => field.field_9 === 4).field_9 = 2;
    },
  );
  const error = {
    icebergCode: 'CORRUPT_DATA',
    message: /Duplicate Parquet field ID 2/,
  };
  await assert.rejects(decodeParquet(bytes, shape), error);
  const file = {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
  await assert.rejects(Array.fromAsync(decodeParquetFile(file, {
    ...shape, fields: [shape.fields[0]],
  })), error);
});

test('rejects an out-of-bounds column range in a cached Parquet file', async (
  ) => {
  const damaged = rewriteFooter(
    encodeParquet(schema, [{ a: 1, b: null }]),
    (metadata) => {
      metadata.field_4[0].field_1[0].field_3.field_9 = -1n;
    },
  );
  const file = {
    size: damaged.length,
    async read(offset, length) {
      return damaged.subarray(offset, offset + length);
    },
  };
  await assert.rejects(
    Array.fromAsync(decodeParquetFile(file, schema)),
    /Invalid Parquet byte range/,
  );
});

test('rejects a Parquet footer that declares more rows than its groups', async (
  ) => {
  const damaged = rewriteFooter(
    encodeParquet(schema, [{ a: 1, b: null }]),
    (metadata) => {
      metadata.field_3 = 2n;
    },
  );
  assert.equal(parquetMetadata(damaged).num_rows, 2n);
  await assert.rejects(
    decodeParquet(damaged, schema),
    /Invalid Parquet row groups/,
  );
});

test(
  'validates required Parquet footer fields and skips malformed optional metadata',
  async () => {
    const rows = [
      { a: 1, b: null },
      { a: 2, b: 0.5 },
    ];
    const bytes = encodeParquet(schema, rows);
    const advisory = rewriteFooter(bytes, (footer) => {
      const chunk = footer.field_4[0].field_1[0];
      chunk.field_5 = 1n;
      chunk.field_3.field_14 = Uint8Array.of(0);
      chunk.field_3.field_12 = { ...chunk.field_3.field_12, field_3: false };
    });
    const [column] = parquetMetadata(advisory).row_groups[0].columns;
    assert.equal(column.offset_index_length, undefined);
    assert.equal(column.meta_data.bloom_filter_offset, undefined);
    assert.equal(column.meta_data.statistics.null_count, undefined);
    assert.deepEqual(await decodeParquet(advisory, schema), rows);

    const invalid = rewriteFooter(bytes, (footer) => {
      footer.field_4[0].field_1[0].field_2 = 4;
    });
    await assert.rejects(
      decodeParquet(invalid, schema),
      /Invalid Parquet column file offset/,
    );
  },
);

test('keeps Parquet V2 data raw when compression grows it', async () => {
  const shape = {
    ...schema,
    fields: [{ id: 1, name: 'data', type: 'string', required: true }],
  };
  const rows = [{ data: 'abc' }, { data: 'x'.repeat(2048) }];
  const bytes = encodeParquet(shape, rows, {
    'write.parquet.compression-codec': 'gzip',
    'write.parquet.encoding.column.data': 'plain',
    'write.parquet.page-row-limit': '1',
  });
  const [column] = parquetMetadata(bytes).row_groups[0].columns;
  assert.equal(column.meta_data.codec, 'GZIP');
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const { page_locations: pageLocations } = readOffsetIndex({
    view,
    offset: Number(column.offset_index_offset),
  });
  const flags = pageLocations.map((page) => {
    const reader = { view, offset: Number(page.offset) };
    const header = readCompactStruct(reader);
    const payload = bytes.subarray(
      reader.offset, reader.offset + header.field_3,
    );
    assert.equal(crc32(payload) | 0, header.field_4);
    return header.field_8.field_7;
  });
  assert.deepEqual(flags, [false, undefined]);
  assert.deepEqual(await decodeParquet(bytes, shape), rows);
});

test(
  'detects value corruption in a checksummed uncompressed Parquet page',
  async () => {
    const projected = {
      ...schema,
      fields: [{ ...schema.fields[0], required: true }],
    };
    const rows = [{ a: 10 }, { a: 20 }, { a: 30 }];
    for (const version of ['v1', 'v2']) {
      const checked = Buffer.from(
        encodeParquet(projected, rows, {
          'write.parquet.page-version': version,
          'write.parquet.compression-codec': 'uncompressed',
          'parquet.enable.dictionary': 'false',
        }),
      );
      const reader = {
        view: new DataView(
          checked.buffer,
          checked.byteOffset,
          checked.byteLength,
        ),
        offset: 4,
      };
      const header = readCompactStruct(reader);
      assert.equal(
        parquetPageTypes[header.field_1],
        version === 'v1' ? 'DATA_PAGE' : 'DATA_PAGE_V2',
      );
      const end = reader.offset + header.field_3;
      assert.equal(
        header.field_4,
        crc32(checked.subarray(reader.offset, end)) | 0,
      );
      const source = {
        size: checked.length,
        async read(offset, length) {
          return checked.subarray(offset, offset + length);
        },
      };
      assert.deepEqual(await decodeParquet(checked, projected), rows);
      assert.deepEqual(
        await Array.fromAsync(decodeParquetFile(source, projected)),
        rows,
      );
      checked[end - 1] ^= 1;
      await assert.rejects(
        decodeParquet(checked, projected),
        /Parquet page checksum mismatch at byte 4/,
      );
      await assert.rejects(
        decodeParquetFile(source, projected).next(),
        /Parquet page checksum mismatch at byte 4/,
      );
    }
  },
);

test(
  'writes the same integer dictionary for packed and ordinary rows, including short final pages',
  async () => {
    const projected = {
      ...schema,
      fields: [{ ...schema.fields[0], required: true }],
    };
    for (const outlier of [false, true]) {
      const rows = Array.from({ length: 4097 }, (_, index) => ({
        a: outlier && index === 4095 ? 7 : -3,
      }));
      const packed = FlatParquetRows.forSchema(projected, 0, true);
      const values = new Int32Array(1);
      for (const { a } of rows) {
        values[0] = a;
        packed.pushInt32(values);
      }
      for (const version of ['v1', 'v2']) {
        const properties = {
          'write.parquet.page-version': version,
          'write.parquet.page-row-limit': '512',
        };
        const { bytes } = encodeParquetForRoll(projected, packed, properties);
        const [column] = parquetMetadata(bytes).row_groups[0].columns;
        assert.ok(column.meta_data.encodings.includes('RLE_DICTIONARY'));
        assert.deepEqual(bytes, encodeParquet(projected, rows, properties));
        assert.deepEqual(await decodeParquet(bytes, projected), rows);
      }
    }
  },
);

test('checksums the levels of Parquet V2 pages with no encoded values', async (
  ) => {
  const projected = { ...schema, fields: [schema.fields[0]] };
  const rows = Array.from({ length: 128 }, (_, index) => ({
    a: index % 4 === 3 ? index : null,
  }));
  const bytes = Buffer.from(
    encodeParquet(projected, rows, {
      'write.parquet.page-version': 'v2',
      'write.parquet.page-row-limit': '3',
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    }),
  );
  const [column] = parquetMetadata(bytes).row_groups[0].columns;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let levelOnlyPage;
  for (const { offset } of pageLocations(bytes, column)) {
    const reader = { view, offset: Number(offset) };
    const header = readCompactStruct(reader);
    assert.equal(parquetPageTypes[header.field_1], 'DATA_PAGE_V2');
    const levels = header.field_8.field_5 + header.field_8.field_6;
    const payload = bytes.subarray(
      reader.offset,
      reader.offset + header.field_3,
    );
    if (payload.length === levels) {
      assert.ok(levels > 0);
      levelOnlyPage ??= reader.offset;
    }
    assert.equal(header.field_4, crc32(payload) | 0);
  }
  assert.notEqual(levelOnlyPage, undefined);
  assert.deepEqual(await decodeParquet(bytes, projected), rows);
  const source = {
    size: bytes.length,
    read: async (offset, length) => bytes.subarray(offset, offset + length),
  };
  assert.deepEqual(
    await Array.fromAsync(decodeParquetFile(source, projected)),
    rows,
  );
  bytes[levelOnlyPage] ^= 1;
  await assert.rejects(
    decodeParquet(bytes, projected),
    /Parquet page checksum mismatch/,
  );
  await assert.rejects(
    decodeParquetFile(source, projected).next(),
    /Parquet page checksum mismatch/,
  );
});

test(
  'writes Parquet checksums with correct chunk sizes and page locations across row groups',
  async () => {
    const projected = {
      ...schema,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'tag', type: 'string', required: false },
        {
          id: 3,
          name: 'items',
          required: true,
          type: {
            type: 'list',
            'element-id': 4,
            'element-required': false,
            element: 'int',
          },
        },
      ],
    };
    const rows = Array.from({ length: 256 }, (_, index) => ({
      id: index,
      tag: index % 7 === 0 ? null : 'tag-' + (index % 3),
      items: index % 5 === 0 ? [] : [index, null],
    }));
    for (const deleteFile of [false, true]) {
      const bytes = encodeParquet(
        projected,
        rows,
        {
          'write.parquet.page-version': 'v1',
          'write.parquet.page-row-limit': '9',
          'write.parquet.row-group-size-bytes': '1500',
          'write.parquet.compression-codec': 'snappy',
          'write.delete.parquet.page-version': 'v2',
          'write.delete.parquet.compression-codec': 'gzip',
          'write.parquet.row-group-size-track-uncompressed': String(deleteFile),
        },
        deleteFile,
      );
      const { row_groups: groups } = parquetMetadata(bytes);
      assert.ok(groups.length > 1);
      const view = new DataView(
        bytes.buffer,
        bytes.byteOffset,
        bytes.byteLength,
      );
      let offset = 4;
      let dictionaries = 0;
      for (const group of groups) {
        const start = offset;
        let uncompressed = 0n;
        for (const chunk of group.columns) {
          const column = chunk.meta_data;
          const chunkStart =
            column.dictionary_page_offset ?? column.data_page_offset;
          const end = offset + Number(column.total_compressed_size);
          assert.equal(chunkStart, BigInt(offset));
          assert.equal(chunk.file_offset, chunkStart);
          const locations = pageLocations(bytes, chunk);
          let pageIndex = 0;
          let uncompressedChunk = 0;
          while (offset < end) {
            const reader = { view, offset };
            const header = readCompactStruct(reader);
            const next = reader.offset + header.field_3;
            assert.ok(next <= end);
            assert.equal(
              header.field_4,
              crc32(bytes.subarray(reader.offset, next)) | 0,
            );
            if (offset < Number(column.data_page_offset)) {
              assert.equal(parquetPageTypes[header.field_1], 'DICTIONARY_PAGE');
              dictionaries++;
            } else {
              assert.equal(
                parquetPageTypes[header.field_1],
                deleteFile ? 'DATA_PAGE_V2' : 'DATA_PAGE',
              );
              assert.equal(locations[pageIndex].offset, BigInt(offset));
              assert.equal(
                locations[pageIndex++].compressed_page_size,
                next - offset,
              );
            }
            uncompressedChunk += reader.offset - offset + header.field_2;
            offset = next;
          }
          assert.equal(pageIndex, locations.length);
          assert.equal(
            column.total_uncompressed_size,
            BigInt(uncompressedChunk),
          );
          uncompressed += column.total_uncompressed_size;
        }
        assert.equal(group.total_byte_size, uncompressed);
        assert.equal(group.total_compressed_size, BigInt(offset - start));
        assert.ok(
          (deleteFile ? uncompressed : group.total_compressed_size) <= 1500n,
        );
      }
      assert.ok(dictionaries > 0);
      assert.deepEqual(await decodeParquet(bytes, projected), rows);
    }
  },
);

test(
  'rejects truncated Parquet columns before synthesizing nullable values',
  async () => {
    const rows = Array.from({ length: 8 }, (_, index) => ({
      a: index,
      b: index + 0.5,
    }));
    const bytes = encodeParquet(schema, rows, {
      'write.parquet.page-row-limit': '3',
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    });
    const [
      {
        columns: [first],
      },
    ] = parquetMetadata(bytes).row_groups;
    const last = pageLocations(bytes, first).at(-1);
    assert.equal(last.first_row_index, 6n);
    const damaged = rewriteFooter(bytes, (metadata) => {
      metadata.field_4[0].field_1[0].field_3.field_7 =
        last.offset - first.meta_data.data_page_offset;
    });
    const file = {
      size: damaged.length,
      async read(offset, length) {
        return damaged.subarray(offset, offset + length);
      },
    };
    await assert.rejects(
      decodeParquet(damaged, schema),
      /Unexpected Parquet column row coverage/,
    );
    await assert.rejects(
      decodeParquetFile(file, schema, {
        parquetPruning: {
          fieldIds: new Set([1]),
          mightMatch: () => true,
          onSkip() {
            assert.fail('A matching group cannot be skipped');
          },
        },
      }).next(),
      /Unexpected Parquet column row coverage/,
    );
    const projection = { ...schema, fields: [schema.fields[1]] };
    assert.deepEqual(
      await Array.fromAsync(decodeParquetFile(file, projection)),
      rows.map(({ b }) => ({ b })),
    );
  },
);

test(
  'retries a full Parquet chunk when an indexed range returns too few values',
  async () => {
    const rows = Array.from({ length: 1024 }, (_, index) => ({
      a: index,
      b: index + 0.5,
    }));
    const stored = {
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], required: true }],
    };
    const bytes = Buffer.from(
      encodeParquet(stored, rows, {
        'write.parquet.page-row-limit': '16',
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
      }),
    );
    const [
      {
        columns: [first, second],
      },
    ] = parquetMetadata(bytes).row_groups;
    assert.ok(first.column_index_length > 0);
    const {
      offset,
      first_row_index: firstRow,
      compressed_page_size: size,
    } = pageLocations(bytes, second)[2];
    const start = Number(offset);
    assert.ok(start > 4 && start + size < bytes.length - 4096);
    const page = Buffer.from(bytes.subarray(start, start + size));
    const reader = {
      view: new DataView(page.buffer, page.byteOffset, page.byteLength),
      offset: 0,
    };
    const header = readCompactStruct(reader);
    assert.equal(parquetPageTypes[header.field_1], 'DATA_PAGE_V2');
    header.field_8.field_1--;
    header.field_8.field_3--;
    const encoded = compactStruct(header);
    assert.equal(encoded.length, reader.offset);
    page.set(encoded);
    const predicate = bindPredicate(schema, {
      op: 'eq',
      column: 'a',
      value: Number(firstRow) + 15,
    });
    let probeReads = 0;
    let skipped = 0n;
    let failPageRead = false;
    const file = {
      size: bytes.length,
      async read(offset, length) {
        if (offset === start && length === size) {
          probeReads++;
          if (failPageRead) {
            throw new Error('Indexed range is unavailable');
          }
          return page;
        }
        return bytes.subarray(offset, offset + length);
      },
    };
    const options = {
      parquetPruning: {
        fieldIds: predicate.fieldIds,
        mightMatch: predicate.mightMatch,
        onSkip(count) {
          skipped += count;
        },
      },
    };
    const decoded = await Array.fromAsync(
      decodeParquetFile(file, schema, options),
    );
    assert.equal(probeReads, 1);
    assert.equal(skipped, 0n);
    assert.deepEqual(decoded, rows);
    failPageRead = true;
    assert.deepEqual(
      await Array.fromAsync(decodeParquetFile(file, schema, options)),
      rows,
    );
    assert.equal(probeReads, 2);
    assert.equal(skipped, 0n);
  },
);

test(
  'Parquet caps pages by row count and byte target while keeping repeated values together',
  async () => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'label', type: 'string', required: false },
        { id: 3, name: 'empty', type: 'int', required: false },
        { id: 4, name: 'amount', type: 'decimal(22,2)', required: false },
        {
          id: 5,
          name: 'items',
          required: false,
          type: {
            type: 'list',
            'element-id': 6,
            'element-required': false,
            element: 'int',
          },
        },
      ],
    };
    const rows = Array.from({ length: 42 }, (_, index) => ({
      id: BigInt(index),
      label: (() => {
        if (index < 7) {
          return null;
        }
        if (index % 2) {
          return 'a'.repeat(100);
        }
        return '𐀀'.repeat(30);
      })(),
      empty: null,
      amount: String(index - 21) + '.00',
      items: (() => {
        if (index === 0) {
          return null;
        }
        if (index === 1) {
          return [];
        }
        if (index === 10) {
          return Array.from({ length: 1000 }, (_, value) => value);
        }
        return [index, null];
      })(),
    }));
    const settings = {
      'write.parquet.page-row-limit': '7',
      'write.parquet.compression-codec': 'uncompressed',
      'write.parquet.page-size-bytes': '17000',
    };
    const bytes = encodeParquet(schema, rows, settings);
    const { row_groups: groups } = parquetMetadata(bytes);
    assert.equal(groups.length, 1);
    for (const column of groups[0].columns) {
      assert.deepEqual(firstPageRows(bytes, column), [0, 7, 14, 21, 28, 35]);
    }
    const [, label, empty, amount, items] = groups[0].columns;
    assert.ok(label.meta_data.dictionary_page_offset > 0n);
    assert.ok(empty.column_index_length > 0);
    assert.equal(empty.meta_data.statistics.null_count, 42n);
    assert.ok(amount.column_index_length > 0);
    assert.ok(items.meta_data.num_values > 42n);
    assert.equal(items.column_index_length, undefined);
    assert.deepEqual(await decodeParquet(bytes, schema), rows);

    const small = encodeParquet(schema, rows, {
      ...settings,
      'write.parquet.page-size-bytes': '32',
    });
    const [id, , , , list] = parquetMetadata(small).row_groups[0].columns;
    assert.deepEqual(
      firstPageRows(small, id),
      Array.from({ length: 14 }, (_, page) => page * 3),
    );
    const starts = firstPageRows(small, list);
    assert.ok(
      starts.includes(11),
      `Expected a new page after the oversized row, got ${starts}`,
    );
    assert.deepEqual(await decodeParquet(small, schema), rows);
  },
);

test(
  'Parquet honors the default page row cap and inherits or overrides it for delete files',
  () => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    const rows = Array.from({ length: 20_003 }, (_, index) => ({
      id: BigInt(index),
    }));
    function verify(records, properties, expected, deleteFile = false) {
      const bytes = encodeParquet(schema, records, properties, deleteFile);
      const { row_groups: groups } = parquetMetadata(bytes);
      assert.equal(groups.length, 1);
      const [column] = groups[0].columns;
      assert.deepEqual(firstPageRows(bytes, column), expected);
      assert.equal(column.column_index_length !== undefined, !deleteFile);
      assert.equal(
        column.meta_data.encoding_stats.at(-1).count,
        expected.length,
      );
    }
    verify(rows, {}, [0, 20_000]);
    const dataSettings = { 'write.parquet.page-row-limit': '4' };
    const deleteSettings = {
      ...dataSettings,
      'write.delete.parquet.page-row-limit': '5',
    };
    const sample = rows.slice(0, 12);
    verify(sample, dataSettings, [0, 4, 8], true);
    verify(sample, deleteSettings, [0, 4, 8]);
    verify(sample, deleteSettings, [0, 5, 10], true);
    for (const value of ['0', '-1', '1.5', '2147483648']) {
      assert.throws(
        () =>
          encodeParquet(schema, sample, {
            'write.parquet.page-row-limit': value,
          }),
        /Invalid property write\.parquet\.page-row-limit/,
      );
      assert.throws(
        () =>
          encodeParquet(
            schema,
            sample,
            { 'write.delete.parquet.page-row-limit': value },
            true,
          ),
        /Invalid property write\.delete\.parquet\.page-row-limit/,
      );
    }
  },
);

test('Parquet required Boolean pages preserve defaults, bounds and Bloom filters', async () => {
  const shape = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      {
        id: 1, name: 'flag', type: 'boolean',
        required: true, 'write-default': true,
      },
    ],
  };
  const rows = Array.from({ length: 83 }, (_, index) =>
    index % 7 === 0 ? {} : { flag: index % 3 === 0 });
  const expected = rows.map(({ flag = true }) => ({ flag }));
  for (const version of ['v1', 'v2']) {
    for (const length of [9, rows.length]) {
      const bytes = encodeParquet(shape, rows.slice(0, length), {
        'write.parquet.page-version': version,
        'write.parquet.page-row-limit': '19',
        'write.parquet.compression-codec': 'uncompressed',
        'write.parquet.bloom-filter-enabled.column.flag': 'true',
        'write.parquet.bloom-filter-max-bytes': '64',
      });
      assert.deepEqual(
        await decodeParquet(bytes, shape), expected.slice(0, length),
      );
      const [{ columns: [{ meta_data: meta }] }] =
        parquetMetadata(bytes).row_groups;
      assert.equal(meta.statistics.min_value, false);
      assert.equal(meta.statistics.max_value, true);
      assert.ok(meta.bloom_filter_offset > 0);
      assert.deepEqual(meta.encodings, ['PLAIN']);
    }
  }
  assert.throws(
    () => encodeParquet(shape, [{ flag: null }]), /Missing required field flag/,
  );
  assert.throws(
    () => encodeParquet(shape, [{ flag: 1 }]), /Expected a boolean/,
  );
  assert.throws(
    () => encodeParquet(shape, [{ flag: true, other: 0 }]),
    /Unknown field other/,
  );
});

test(
  'Parquet selects the requested physical page version for data and delete files',
  async () => {
    const bool = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'flag', type: 'boolean', required: false }],
    };
    const rows = Array.from({ length: 24 }, (_, i) => ({
      flag: i % 5 === 0 ? null : i % 2 === 0,
    }));
    const dataKey = 'write.parquet.page-version';
    const deleteKey = 'write.delete.parquet.page-version';
    for (const [settings, deleteFile, expectV1] of [
      [{}, false, false],
      [{ [dataKey]: 'v1' }, false, true],
      [{ [dataKey]: 'PARQUET_1_0' }, true, true],
      [{ [dataKey]: 'PARQUET_2_0' }, false, false],
      [{ [dataKey]: 'v1', [deleteKey]: 'v2' }, true, false],
      [{ [dataKey]: 'v2', [deleteKey]: 'PARQUET_1_0' }, true, true],
      [{ [deleteKey]: 'v1' }, false, false],
    ]) {
      const bytes = encodeParquet(
        bool,
        rows,
        { ...settings, 'write.parquet.compression-codec': 'gzip' },
        deleteFile,
      );
      const [column] = parquetMetadata(bytes).row_groups[0].columns;
      const type = expectV1 ? 'DATA_PAGE' : 'DATA_PAGE_V2';
      assert.deepEqual(column.meta_data.encoding_stats, [
        { page_type: type, encoding: 'PLAIN', count: 1 },
      ]);
      const view = new DataView(
        bytes.buffer,
        bytes.byteOffset,
        bytes.byteLength,
      );
      const header = readCompactStruct({
        view,
        offset: Number(column.meta_data.data_page_offset),
      });
      assert.equal(parquetPageTypes[header.field_1], type);
      assert.equal(
        expectV1 ? header.field_5.field_1 : header.field_8.field_1,
        rows.length,
      );
      const offsetIndex = readCompactStruct({
        view,
        offset: Number(column.offset_index_offset),
      });
      assert.equal(offsetIndex.field_1.length, 1);
      const [location] = offsetIndex.field_1;
      assert.equal(location.field_1, column.meta_data.data_page_offset);
      assert.equal(BigInt(location.field_3), 0n);
      assert.equal(column.column_index_offset, undefined);
      assert.deepEqual(await decodeParquet(bytes, bool), rows);
    }
    assert.throws(
      () => encodeParquet(bool, rows, { [dataKey]: 'v3' }),
      /Invalid property write\.parquet\.page-version=v3/,
    );
    assert.throws(
      () => encodeParquet(bool, rows, { [deleteKey]: '' }, true),
      /Invalid property write\.delete\.parquet\.page-version=/,
    );
  },
);

test('reads across an unrecognized Parquet page type', async () => {
  const shape = {
    ...schema,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const extension = Buffer.from('extension');
  function file(checksum) {
    const dataPage = (value) => {
      const payload = Buffer.alloc(4);
      payload.writeInt32LE(value);
      return parquetV1Page(payload, 1);
    };
    return parquetFixture(
      [{ field_1: 1, field_3: 0, field_4: 'id', field_9: 1 }],
      [{
        path: ['id'],
        type: 1,
        pages: [
          dataPage(7),
          {
            count: 0,
            encoding: 0,
            bytes: Buffer.concat([
              compactStruct({
                field_1: 99,
                field_2: extension.length,
                field_3: extension.length,
                field_4: checksum,
              }),
              extension,
            ]),
          },
          dataPage(9),
        ],
      }],
      2,
    );
  }
  const checksum = crc32(extension) | 0;
  const bytes = file(checksum);
  const expected = [{ id: 7 }, { id: 9 }];
  assert.deepEqual(await decodeParquet(bytes, shape), expected);
  assert.deepEqual(await decodeParquetFileRows({
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  }, shape), expected);
  await assert.rejects(decodeParquet(file(checksum ^ 1), shape), {
    icebergCode: 'CORRUPT_DATA',
    message: /checksum mismatch/,
  });
});

test('keeps literal and nested Parquet page index paths distinct', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-parquet-paths-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const shape = {
    ...schema,
    fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'a.b', type: 'string', required: true },
      {
        id: 3,
        name: 'a',
        required: true,
        type: {
          type: 'struct',
          fields: [{ id: 4, name: 'b', type: 'string', required: true }],
        },
      },
    ],
  };
  const rows = Array.from({ length: 512 }, (_, id) => ({
    id,
    'a.b': `literal ${id} ${'x'.repeat(512)}`,
    a: { b: `nested ${id} ${'y'.repeat(512)}` },
  }));
  const target = 257;
  for (const encryption of [undefined, fixtureEncryption]) {
    const initial = await LocalTable.create(
      join(directory, String(Boolean(encryption))),
      shape,
      {
        formatVersion: 3,
        properties: {
          'write.parquet.page-row-limit': '16',
          'write.parquet.compression-codec': 'uncompressed',
          'parquet.enable.dictionary': 'false',
          ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
        },
      },
    );
    const table = await initial.append(rows, { encryption });
    const [{ file }] = await table.planFiles({ encryption });
    const bytes = Buffer.from(await localFileIO.read(file.path));
    const range = await openRangeFile(localFileIO, file.path, file.fileSize);
    let group;
    try {
      const modular = encryption && await openModularParquet(
        range, file.keyMetadata, file.path,
      );
      const metadata = modular ? modular.metadata : parquetMetadata(bytes);
      [group] = metadata.row_groups;
      const source = modular ? modular.pageIndexes(group, 0) : {
        footerOffset: bytes.length - 8 - bytes.readUInt32LE(bytes.length - 8),
        async read(start, end) {
          return bytes.subarray(start, end);
        },
      };
      const literal = JSON.stringify(['a.b']);
      const nested = JSON.stringify(['a', 'b']);
      const { locations } = await planParquetProjectionPages(
        source, group, new Set([literal, nested]), [[target, target + 1]],
        rows.length,
      );
      assert.deepEqual(Object.keys(locations), [literal, nested]);
      assert.notEqual(
        locations[literal][0].offset, locations[nested][0].offset,
      );
    } finally {
      await range.close?.();
    }
    const reads = [];
    const opened = await IcebergTable.fromMetadata(
      table.metadataLocation, traceFileRanges(localFileIO, file.path, reads),
    );
    assert.deepEqual(await Array.fromAsync(opened.scan({
      where: { op: 'eq', column: 'id', value: target },
      encryption,
    })), [rows[target]]);
    for (const { meta_data: column } of group.columns.slice(1)) {
      const start = column.data_page_offset;
      const end = start + column.total_compressed_size;
      assert.ok(reads.some(([from, to]) => from >= start && to <= end));
      assert.ok(!reads.some(([from, to]) => from <= start && to >= end));
    }
  }
});
