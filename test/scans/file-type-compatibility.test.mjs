import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable, stringifyIcebergJson } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import {
  decodeAvro,
  decodeAvroFile,
  decodeRows,
  encodeRows,
} from 'iceberg-typescript/avro';
import { decodeOrc, decodeOrcFile } from 'iceberg-typescript/orc';
import {
  decodeParquet,
  decodeParquetFile,
  encodeParquet,
} from 'iceberg-typescript/parquet';
import { encodeOrc } from '../../dist/orc/write/index.js';
import { readRowBatches } from '../../dist/io/read-data-file.js';
import { FileContent } from '../../dist/manifests/index.js';

function field(id, name, type) {
  return { id, name, type, required: false };
}

function schema(...fields) {
  return { type: 'struct', 'schema-id': 0, fields };
}

test('rejects unsupported row formats before reading the object', async () => {
  let reads = 0;
  const unavailable = new Error('Object is unavailable');
  const io = {
    async read() {
      reads++;
      throw unavailable;
    },
  };
  const file = {
    path: 'data', format: 'PUFFIN', content: FileContent.Data,
    fileSize: 1n, recordCount: 1n, partition: {},
  };
  const requested = schema(field(1, 'id', 'int'));
  await assert.rejects(readRowBatches(io, file, requested).next(), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.equal(reads, 0);
  await assert.rejects(
    readRowBatches(io, { ...file, format: 'AVRO' }, requested).next(),
    (error) => error === unavailable,
  );
  assert.equal(reads, 1);
});

function range(bytes) {
  return {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
}

const codecs = [
  {
    format: 'Parquet',
    encode: encodeParquet,
    decode: decodeParquet,
    stream: decodeParquetFile,
  },
  {
    format: 'ORC',
    encode: (definition, rows) => encodeOrc(definition, rows).bytes,
    decode: (bytes, definition) => [...decodeOrc(bytes, definition)],
    stream: decodeOrcFile,
  },
  {
    format: 'Avro',
    encode: encodeRows,
    decode: (bytes, definition) => [
      ...decodeRows(decodeAvro(bytes), definition),
    ],
    stream: decodeAvroFile,
  },
];

function incompatible(format, column, id, stored, requested) {
  return {
    icebergCode: 'INVALID_ARGUMENT',
    message: `${format} column "${column}" (field ${id}) is ${stored}` +
      ` and cannot be read as ${requested}`,
  };
}

for (const { format, encode, decode, stream } of codecs) {
  test(`${format} rejects incompatible projections before yielding rows`,
    async () => {
      const requested = schema(field(3, 'half', 'double'));
      for (const [type, half] of [
        ['decimal(23,1)', '1.5'],
        ['decimal(23,1)', null],
        ['decimal(8,1)', '1.5'],
      ]) {
        const bytes = await encode(schema(field(3, 'half', type)), [{ half }]);
        const error = incompatible(format, 'half', 3, type, 'double');
        await assert.rejects(async () => decode(bytes, requested), error);
        await assert.rejects(stream(range(bytes), requested).next(), error);
        const unselected = await decode(
          bytes, schema(field(4, 'absent', 'int')),
        );
        assert.deepEqual(unselected, [{ absent: null }]);
      }
    },
  );

  test(`${format} checks nested column types under an all-null parent`,
    async () => {
      for (const [name, container] of [
        ['half', (type) => ({
          type: 'struct',
          fields: [field(3, 'half', type)],
        })],
        ['element', (type) => ({
          type: 'list',
          'element-id': 3,
          'element-required': false,
          element: type,
        })],
        ['value', (type) => ({
          type: 'map',
          'key-id': 4,
          'value-id': 3,
          'value-required': false,
          key: 'string',
          value: type,
        })],
      ]) {
        const nested = (type) => schema(field(2, 'parent', container(type)));
        const bytes = await encode(nested('decimal(23,1)'), [{ parent: null }]);
        const error = incompatible(
          format, `parent.${name}`, 3, 'decimal(23,1)', 'double',
        );
        await assert.rejects(
          async () => decode(bytes, nested('double')), error,
        );
        await assert.rejects(
          stream(range(bytes), nested('double')).next(), error,
        );
      }
    },
  );

  test(`${format} preserves numeric and v3 date promotions`, async () => {
    const stored = schema(
      field(1, 'id', 'int'),
      field(2, 'ratio', 'float'),
      field(3, 'half', 'decimal(8,1)'),
      field(4, 'day', 'date'),
    );
    const projected = (decimal) => schema(
      field(1, 'id', 'long'),
      field(2, 'ratio', 'double'),
      field(3, 'half', decimal),
      field(4, 'day', 'timestamp_ns'),
    );
    const bytes = await encode(stored, [
      { id: 1, ratio: 1.5, half: '1.5', day: 1 },
    ]);
    const expected = [
      { id: 1n, ratio: 1.5, half: '1.5', day: 86_400_000_000_000n },
    ];
    assert.deepEqual(await decode(bytes, projected('decimal(12,1)')), expected);
    assert.deepEqual(
      await Array.fromAsync(stream(range(bytes), projected('decimal(12,1)'))),
      expected,
    );
    for (const target of ['decimal(4,1)', 'decimal(12,2)']) {
      await assert.rejects(
        stream(range(bytes), projected(target)).next(),
        incompatible(format, 'half', 3, 'decimal(8,1)', target),
      );
    }
  });

  test(`${format} ignores imported physical metrics for an unknown field`,
    async (t) => {
      const directory = await mkdtemp(join(tmpdir(), 'iceberg-unknown-scan-'));
      t.after(() => rm(directory, { recursive: true, force: true }));
      const id = field(1, 'id', 'int');
      const source = await LocalTable.create(
        join(directory, 'source'), schema(id, field(2, 'value', 'int')),
        { formatVersion: 3 },
      );
      const written = await source.append(
        [{ id: 1, value: 12 }, { id: 2, value: 34 }],
        { format: format.toLowerCase() },
      );
      const [{ file }] = await written.planFiles();
      assert.equal(file.nullCounts.get(2), 0n);

      const target = await LocalTable.create(
        join(directory, 'target'), schema(id, field(2, 'value', 'unknown')),
        { formatVersion: 3 },
      );
      const imported = await target.appendFiles([
        { ...file, firstRowId: null },
      ]);
      const expected = [{ id: 1, value: null }, { id: 2, value: null }];
      const filters = [
        { op: 'is-null', column: 'value' },
        { op: 'is-null', child: { type: 'reference', id: 2 } },
        { op: 'not', predicate: { op: 'not-null', column: 'value' } },
      ];
      for (const where of filters) {
        assert.deepEqual(
          await Array.fromAsync(imported.scan({ where })), expected,
        );
        assert.equal(await imported.countRows({ where }), 2n);
      }
      const where = filters[0];
      const batches = await Array.fromAsync(scanArrow(imported, { where }));
      assert.deepEqual(
        batches.flatMap((batch) => [...batch.getChild('value')]), [null, null],
      );
      assert.equal(
        await imported.countRows({
          where: { op: 'not-null', column: 'value' },
        }),
        0n,
      );
      assert.equal(await (await imported.deleteWhere(where)).countRows(), 0n);
    },
  );
}

test('table scan reports the file path for an incompatible field', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-read-type-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const empty = await LocalTable.create(
    directory, schema(field(3, 'half', 'decimal(8,1)')),
  );
  const table = await empty.append([{ half: null }]);
  const [task] = await table.planFiles();
  const metadata = structuredClone(table.metadata);
  metadata.schemas[0].fields[0].type = 'double';
  const incompatibleTable = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(metadata), table.metadataLocation,
  );
  await assert.rejects(incompatibleTable.scan().next(), {
    icebergCode: 'INVALID_ARGUMENT',
    message: 'Parquet column "half" (field 3) in ' +
      JSON.stringify(task.file.path) +
      ' is decimal(8,1) and cannot be read as double',
  });
});
