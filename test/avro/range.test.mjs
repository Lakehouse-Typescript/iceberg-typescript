import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { scanRangeOpeners } from '../../dist/io/files/file-io.js';
import {
  AVRO_READ_WINDOW,
  compile,
  decodeAvro,
  decodeAvroBatches,
  decodeAvroFile,
  encodeAvro,
} from '../../dist/avro/index.js';
import {
  avroBlockLimits, readAvroBlockPrefix,
} from '../../dist/avro/container/index.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import { schema } from './range-fixture.mjs';

test('reads Avro block prefixes at the compact encoding boundaries', () => {
  const long = compile('long');
  const limits = avroBlockLimits();
  for (const [count, size] of [
    [0, 0], [63, 63], [63, 64], [63, 8191], [63, 8192], [64, 8191],
  ]) {
    const bytes = Buffer.concat([
      Buffer.from([255]),
      long.toBuffer(BigInt(count)),
      long.toBuffer(BigInt(size)),
    ]);
    assert.deepEqual(readAvroBlockPrefix(bytes, 1, limits), {
      count, size, offset: bytes.length,
    });
  }
  for (const count of [1n, 64n]) {
    const countBytes = long.toBuffer(count);
    assert.throws(() => readAvroBlockPrefix(
      Buffer.concat([countBytes, Buffer.from([128])]), 0, limits,
    ), { icebergCode: 'CORRUPT_DATA', message: 'Invalid Avro block size' });
    assert.throws(() => readAvroBlockPrefix(
      Buffer.concat([countBytes, long.toBuffer(-1n)]), 0, limits,
    ), { icebergCode: 'CORRUPT_DATA', message: 'Invalid Avro block size' });
  }
  assert.throws(() => readAvroBlockPrefix(
    Buffer.concat([long.toBuffer(9007199254740993n), long.toBuffer(1n)]),
    0, limits,
  ), { icebergCode: 'DATA_SIZE_LIMIT', message: /9007199254740993 records/ });
});

for (const encryption of [undefined, fixtureEncryption]) {
  test(`streams ${encryption ? 'encrypted' : 'plaintext'
    } Avro through data file ranges`, async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-avro-ranges-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const initial = await LocalTable.create(directory, schema, {
      formatVersion: encryption ? 3 : 1,
      properties: {
        'write.avro.compression-codec': 'uncompressed',
        ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
      },
    });
    const rows = Array.from({ length: 5000 }, (_, index) => ({
      id: BigInt(index),
      value: String(index).padStart(encryption ? 650 : 128, 'x'),
    }));
    const table = await initial.append(rows, { format: 'avro', encryption });
    const [{ file }] = await table.planFiles({ encryption });
    let bytesRead = 0;
    const io = {
      ...localFileIO,
      read(path) {
        assert.notEqual(path, file.path, 'used a whole-file read');
        return localFileIO.read(path);
      },
      readRange(path, offset, length) {
        if (path === file.path) {
          bytesRead += length;
        }
        return localFileIO.readRange(path, offset, length);
      },
    };
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, io);
    const options = {
      columns: ['id'],
      encryption,
      lineage: Boolean(encryption),
    };
    const scan = opened.scan(options);
    const expected = rows.map(({ id }) =>
      encryption
        ? {
            id,
            _row_id: id,
            _last_updated_sequence_number: 1n,
          }
        : { id },
    );
    assert.deepEqual(await scan.next(), { done: false, value: expected[0] });
    await scan.return();
    assert.ok(
      bytesRead > 0 && bytesRead < Number(file.fileSize) / 2,
      `The first row read ${bytesRead} of ${file.fileSize} bytes`,
    );
    assert.deepEqual(await Array.fromAsync(opened.scan(options)), expected);
    await assert.rejects(
      opened.scan({
        ...options,
        readLimits: { avroStoredBlockBytes: 32 },
      }).next(),
      { icebergCode: 'DATA_SIZE_LIMIT', message: /Avro stored block size/ },
    );
    const wholeFile = await IcebergTable.fromMetadata(table.metadataLocation, {
      read: localFileIO.read,
    });
    assert.deepEqual(await Array.fromAsync(wholeFile.scan(options)), expected);
    const batches = await Array.fromAsync(
      opened.scanRowBatches({ ...options, batchSize: 17, limit: 20 }),
    );
    assert.deepEqual(
      batches.map((batch) => batch.length),
      [17, 3],
    );
    assert.deepEqual(batches.flat(), expected.slice(0, 20));
  });
}

test(
  'reads Avro position and equality deletes through ranges and keeps physical row positions',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-avro-delete-ranges-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 2,
      properties: {
        'write.avro.compression-codec': 'uncompressed',
        'write.delete.avro.compression-codec': 'uncompressed',
      },
    });
    const rows = Array.from({ length: 2500 }, (_, index) => ({
      id: BigInt(index),
      value: String(index).padStart(100, 'x'),
    }));
    table = await table.append(rows, { format: 'avro' });
    const [{ file: data }] = await table.planFiles();
    const positions = [...rows.slice(0, 850).map((row) => row.id), 1024n];
    table = await table.deletePositions(
      positions.map((position) => ({ path: data.path, position })),
      { format: 'avro' },
    );
    const equalRows = rows.slice(1300, 2100);
    table = await table.deleteEqual(
      ['value'],
      equalRows.map(({ value }) => ({ value })),
      { format: 'avro' },
    );
    const [{ file, deletes }] = await table.planFiles();
    assert.equal(deletes.length, 2);
    const files = [file, ...deletes.map(({ file }) => file)];
    assert.ok(files.every((file) => file.fileSize > 65_536n));
    const content = new Set(files.map((file) => file.path));
    const read = new Set();
    const io = {
      ...localFileIO,
      read(path) {
        assert.ok(!content.has(path), 'used a whole-file read');
        return localFileIO.read(path);
      },
      readRange(path, offset, length) {
        if (content.has(path)) {
          read.add(path);
        }
        return localFileIO.readRange(path, offset, length);
      },
    };
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, io);
    const removed = new Set([...positions, ...equalRows.map((row) => row.id)]);
    const expected = rows
      .filter(({ id }) => !removed.has(id))
      .map(({ id }) => ({ id }));
    assert.deepEqual(
      await Array.fromAsync(opened.scan({ columns: ['id'] })),
      expected,
    );
    assert.deepEqual(
      (
        await Array.fromAsync(
          opened.scanRowBatches({ columns: ['id'], batchSize: 119 }),
        )
      ).flat(),
      expected,
    );
    assert.deepEqual(read, content);
  },
);

test('applies Avro block limits to standalone readers', async () => {
  const writer = {
    type: 'record',
    name: 'items',
    fields: [
      { name: 'id', type: 'long', 'field-id': 1 },
      { name: 'value', type: 'string', 'field-id': 2 },
    ],
  };
  const rows = [{ id: 0n, value: 'x'.repeat(127) }];
  // One byte for the ID, two for the string length, and 127 for the text.
  const limit = 130;
  const bytes = encodeAvro(writer, rows, {}, 'null');
  const file = {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
  for (const key of ['avroStoredBlockBytes', 'avroDecodedBlockBytes']) {
    const exact = { readLimits: { [key]: limit } };
    assert.deepEqual(
      Array.from(decodeAvro(bytes, exact).records, (record) => ({ ...record })),
      rows,
    );
    assert.deepEqual(
      await Array.fromAsync(decodeAvroFile(file, schema, exact)), rows,
    );
    const smaller = { readLimits: { [key]: limit - 1 } };
    assert.throws(() => [...decodeAvro(bytes, smaller).records], {
      icebergCode: 'DATA_SIZE_LIMIT',
    });
    await assert.rejects(
      decodeAvroFile(file, schema, smaller).next(),
      { icebergCode: 'DATA_SIZE_LIMIT' },
    );
  }
  for (const codec of ['deflate', 'snappy', 'zstandard']) {
    const compressed = encodeAvro(writer, rows, {}, codec);
    assert.throws(() => [...decodeAvro(compressed, {
      readLimits: { avroDecodedBlockBytes: limit - 1 },
    }).records], { icebergCode: 'DATA_SIZE_LIMIT' });
  }
  const multiple = encodeAvro(writer, [...rows, ...rows], {}, 'null');
  assert.throws(() => [...decodeAvro(multiple, {
    readLimits: { avroBlockRecords: 1 },
  }).records], { icebergCode: 'DATA_SIZE_LIMIT' });
});

test('shares Avro collection limits within each nested record', async () => {
  const writer = {
    type: 'record',
    name: 'items',
    fields: [{
      name: 'values',
      'field-id': 1,
      type: {
        type: 'array',
        'element-id': 2,
        items: { type: 'array', 'element-id': 3, items: 'int' },
      },
    }],
  };
  const shape = {
    ...schema,
    fields: [{
      name: 'values',
      id: 1,
      required: true,
      type: {
        type: 'list',
        'element-id': 2,
        'element-required': true,
        element: {
          type: 'list',
          'element-id': 3,
          'element-required': true,
          element: 'int',
        },
      },
    }],
  };
  const rows = [{ values: [[1], [2, 3]] }, { values: [[4], [5, 6]] }];
  const bytes = encodeAvro(writer, rows, {}, 'null');
  const file = {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
  const exact = { readLimits: { avroCollectionItems: 5 } };
  assert.deepEqual(await Array.fromAsync(decodeAvroFile(file, shape, exact)),
    rows);
  const smaller = { readLimits: { avroCollectionItems: 4 } };
  assert.throws(() => [...decodeAvro(bytes, smaller).records], {
    icebergCode: 'DATA_SIZE_LIMIT', message: /Avro collection item/,
  });
  await assert.rejects(decodeAvroFile(file, shape, smaller).next(), {
    icebergCode: 'DATA_SIZE_LIMIT', message: /Avro collection item/,
  });
});

test(
  'reads Avro headers and blocks that span multiple ranges and validates sync markers',
  async () => {
    const writer = {
      type: 'record',
      name: 'items',
      fields: [
        { name: 'id', type: 'long', 'field-id': 1 },
        { name: 'value', type: 'string', 'field-id': 2 },
      ],
    };
    const records = [
      { id: 1n, value: 'x'.repeat(129 * 1024) },
      { id: 2n, value: 'next block' },
    ];
    const bytes = encodeAvro(
      writer,
      records,
      { description: 'x'.repeat(100 * 1024) },
      'null',
    );
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return new Uint8Array(
          bytes.buffer,
          bytes.byteOffset + offset,
          length,
        );
      },
    };
    assert.deepEqual(
      await Array.fromAsync(decodeAvroFile(source, schema)),
      records,
    );
    bytes[bytes.length - 1] ^= 255;
    await assert.rejects(
      Array.fromAsync(decodeAvroFile(source, schema)),
      /Invalid Avro sync marker/,
    );
  },
);

test(
  'verifies trailing Avro data after the consumer advances past a full row batch',
  () => {
    const writer = {
      type: 'record',
      name: 'items',
      fields: [
        { name: 'id', type: 'long', 'field-id': 1 },
        { name: 'value', type: 'string', 'field-id': 2 },
      ],
    };
    const record = { id: 1n, value: 'last row' };
    const bytes = encodeAvro(writer, [record], {}, 'null');
    const header = compile({ type: 'map', values: 'bytes' }).decode(bytes, 4);
    const encoding = compile('long');
    const count = encoding.decode(bytes, header.offset + 16);
    const size = encoding.decode(bytes, count.offset);
    const end = size.offset + Number(size.value);
    const corrupt = Buffer.concat([
      bytes.subarray(0, count.offset),
      encoding.toBuffer(size.value + 1n),
      bytes.subarray(size.offset, end),
      Buffer.from([0]),
      bytes.subarray(end),
    ]);
    const [batch] = decodeAvroBatches(corrupt, schema);
    const append = batch.readRows();
    const result = [];
    assert.equal(append(result, 1), false);
    assert.deepEqual(result, [record]);
    assert.throws(() => append([], 1), /Unexpected data after Avro records/);
  },
);

for (const size of [32_000, 92_000]) {
  test(`rechecks a local Avro file with ${size
    } bytes of binary data before reusing cached blocks`, async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-avro-local-cache-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const path = join(directory, 'data.avro');
    const writer = {
      type: 'record',
      name: 'items',
      fields: [
        { name: 'id', type: 'long', 'field-id': 1 },
        { name: 'value', type: 'bytes', 'field-id': 2 },
      ],
    };
    let seed = 135921163;
    const original = Buffer.alloc(size);
    for (let index = 0; index < original.length; index++) {
      seed ^= seed << 13;
      seed ^= seed >>> 17;
      seed ^= seed << 5;
      original[index] = seed;
    }
    const changed = Buffer.from(original);
    changed[0] ^= 1;
    const encode = (value) =>
      encodeAvro(writer, [{ id: 1n, value }], {}, 'deflate');
    const first = encode(original);
    const next = encode(changed);
    assert.equal(first.length > AVRO_READ_WINDOW, size > AVRO_READ_WINDOW);
    assert.equal(next.length, first.length);
    await writeFile(path, first);
    const binarySchema = {
      ...schema,
      fields: [schema.fields[0], { ...schema.fields[1], type: 'binary' }],
    };
    let table = await LocalTable.create(join(directory, 'table'), binarySchema);
    table = await table.appendFiles([await table.describeDataFile(path)]);
    const reopened = await IcebergTable.fromMetadata(table.metadataLocation);
    const open = scanRangeOpeners.get(localFileIO);
    let bytesRead = 0;
    let opens = 0;
    let closes = 0;
    scanRangeOpeners.set(localFileIO, async (...args) => {
      const range = await open(...args);
      if (!args[0].endsWith('/data.avro')) {
        return range;
      }
      opens++;
      return {
        ...range,
        read(offset, length, signal) {
          bytesRead += length;
          return range.read(offset, length, signal);
        },
        close() {
          closes++;
          return range.close();
        },
      };
    });
    t.after(() => scanRangeOpeners.set(localFileIO, open));
    const reads = [];
    for (const handle of [table, reopened, table, reopened]) {
      bytesRead = 0;
      const [row] = await Array.fromAsync(handle.scan());
      assert.deepEqual(row.value, original);
      row.value[0] ^= 8;
      reads.push(bytesRead);
    }
    if (size > AVRO_READ_WINDOW && !process.versions.deno) {
      assert.ok(
        reads[2] < reads[0] && reads[3] < reads[1],
        JSON.stringify(reads),
      );
    } else if (size <= AVRO_READ_WINDOW) {
      assert.deepEqual(reads, Array(4).fill(first.length));
    } else {
      assert.deepEqual(reads.slice(2), reads.slice(0, 2));
    }
    await writeFile(path, next);
    for (const handle of [reopened, table]) {
      const [row] = await Array.fromAsync(handle.scan());
      assert.deepEqual(row.value, changed);
    }
    assert.equal(opens, 6);
    assert.equal(closes, opens);
  });
}

test('reads Avro ranges from a source that reuses its buffer', async () => {
  const records = [{ id: 1n, value: 'x'.repeat(3 * AVRO_READ_WINDOW) }];
  const avroSchema = {
    type: 'record', name: 'row',
    fields: [
      { name: 'id', type: 'long', 'field-id': 1 },
      { name: 'value', type: 'string', 'field-id': 2 },
    ],
  };
  const headers = [{}, { description: 'd'.repeat(2 * AVRO_READ_WINDOW) }];
  for (const metadata of headers) {
    const bytes = encodeAvro(avroSchema, records, metadata, 'null');
    const scratch = new Uint8Array(bytes.length);
    const file = {
      size: bytes.length,
      async read(offset, length) {
        scratch.set(bytes.subarray(offset, offset + length));
        return scratch.subarray(0, length);
      },
    };
    const decoded = await Array.fromAsync(decodeAvroFile(file, schema));
    assert.deepEqual(decoded, records);
  }
});
