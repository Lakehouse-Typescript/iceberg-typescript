import { ints, utf8Buffers } from '../arrow/read.mjs';
import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import { mockMethod } from '../runtime/helpers.mjs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createMetadata } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { withReadSignal } from '../../dist/io/files/file-io.js';
import { localFileIO } from '../../dist/io/local/file-io.js';
import { Encoding, Stream } from '../../dist/orc/schema.js';
import { orcWriteStream } from '../../dist/orc/write/encryption.js';
import { orcTypeMessage, orcWriteSchema } from '../../dist/orc/write/schema.js';
import {
  OrcProtoWriter,
  orcWriteBits,
  orcWriteIntegers,
} from '../../dist/orc/write/wire.js';
import { readEqualityKeys } from '../../dist/scan/deletes.js';
import { readRowBatches } from '../../dist/io/read/data-file.js';

test('checks local ORC length before reading a file marked as small', async (
  t) => {
  const directory = await fs.mkdtemp(join(tmpdir(), 'iceberg-orc-size-'));
  const path = join(directory, 'data.orc');
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  await fs.writeFile(path, new Uint8Array(2 * 1024 * 1024));

  const original = fs.readFile;
  mockMethod(t, fs, 'readFile', (location, options) => {
    assert.notEqual(
      location,
      path,
      'ORC should verify size before reading the file',
    );
    return original(location, options);
  });
  const file = { format: 'ORC', path, fileSize: 64n };
  const schema = { type: 'struct', 'schema-id': 0, fields: [] };
  await assert.rejects(
    readRowBatches(localFileIO, file, schema).next(),
    /Unexpected length for data file/,
  );
});

function javaOrcCacheInput() {
  // Four uncompressed rows written by Apache Iceberg's GenericOrcWriter.
  const input = Buffer.from(
    [
      'T1JDCgYSBAgEUAAKGgoCAAASFAgEEg4I/////w8Q/v///w8YA1AAChgKBQAAAAAA' +
        'Eg8IAyIJCgASA+mbqhgMUAEKEgoGAAAA',
      'AAAAEggIA0ICCAZQAfYD/////w/+////DwAAAAF//////9BAAqBCATDpm6r/0AD/' +
        'B0IChAoGCAYQABgICgYIBhABGBwKBggG',
      'EAIYGgoGCAYQAxgUCgYIARABGBQKBggAEAIYAgoGCAEQAhgDCgYIAhACGAMKBggD' +
        'EAIYAwoGCAAQAxgCCgYIARADGAMKBggC',
      'EAMYAxICCAASAggCEgQIAxACEgIIAgo9CgQIBFAAChYIBBIOCP////8PEP7///8P' +
        'GANQAFgUChEIAyIJCgASA+mbqhgMUAFY',
      'CwoKCANCAggGUAFYCAgDEO4BGgoIAxBSGCcgcigEIhgIDBIDAQIDGgJpZBoEdGV4' +
        'dBoFYnl0ZXMiLQgDOg8KCmljZWJlcmcu',
      'aWQSATE6GAoQaWNlYmVyZy5yZXF1aXJlZBIEdHJ1ZSIuCAc6DwoKaWNlYmVyZy5p' +
        'ZBIBMjoZChBpY2ViZXJnLnJlcXVpcmVk',
      'EgVmYWxzZSJNCAg6HQoTaWNlYmVyZy5iaW5hcnktdHlwZRIGQklOQVJZOg8KCmlj' +
        'ZWJlcmcuaWQSATM6GQoQaWNlYmVyZy5y',
      'ZXF1aXJlZBIFZmFsc2UwBDoECARQADoWCAQSDgj/////DxD+////DxgDUABYFDoR' +
        'CAMiCQoAEgPpm6oYDFABWAs6CggDQgII',
      'BlABWAhAkE5IAFgBYgUxLjkuOQimAhAAIgIADCg/MAmC9AMDT1JDFA==',
    ].join(''),
    'base64',
  );
  return input;
}

test(
  'keeps cached ORC columns private across reads and file replacement',
  async (t) => {
    const directory = await fs.mkdtemp(join(tmpdir(), 'iceberg-orc-cache-'));
    const path = join(directory, 'data.orc');
    t.after(() => fs.rm(directory, { recursive: true, force: true }));

    const input = javaOrcCacheInput();
    await fs.writeFile(path, input);
    const file = { format: 'ORC', path, fileSize: BigInt(input.length) };
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'text', type: 'string', required: false },
        { id: 3, name: 'bytes', type: 'binary', required: false },
      ],
    };
    const missing = {
      id: 4,
      name: 'missing_key',
      type: 'int',
      required: false,
    };
    const equalitySchema = { ...schema, fields: [...schema.fields, missing] };
    const table = createMetadata(directory, equalitySchema, {
      formatVersion: 2,
    });
    const deletion = {
      ...file,
      content: 2,
      partition: {},
      recordCount: 4n,
      equalityIds: [4],
    };
    await assert.rejects(
      readEqualityKeys(
        localFileIO,
        deletion,
        equalitySchema,
        [[missing]],
        {},
        undefined,
        table,
      ),
      /Missing equality field ID 4 in delete file/,
    );
    async function readColumns() {
      const io = withReadSignal(localFileIO, new AbortController().signal);
      const [batch] = await Array.fromAsync(readRowBatches(io, file, schema));
      const columns = batch.readColumns();
      assert.equal(columns.rowCount, 4);
      return [columns.takeColumns(2), columns.takeColumns(2)];
    }
    const expected = [
      [
        [-2_147_483_648, -1],
        ['雪', ''],
        [Buffer.from([0, 255]), Buffer.alloc(0)],
      ],
      [
        [0, 2_147_483_647],
        [null, '雪'],
        [null, Buffer.from([7])],
      ],
    ];
    assert.deepEqual(await readColumns(), expected);
    for (let trial = 0; trial < 2; trial++) {
      const actual = await readColumns();
      assert.deepEqual(actual, expected);
      actual[0][0][0] = 17;
      actual[0][1][0] = 'changed';
      actual[0][2][0].fill(0);
    }
    assert.deepEqual(await readColumns(), expected);

    const initial = await LocalTable.create(join(directory, 'table'), schema, {
      formatVersion: 2,
    });
    const registered = await initial.appendFiles([
      await initial.describeDataFile(path),
    ]);
    const readArrow = () =>
      Array.fromAsync(
        scanArrow(registered, { columns: ['id', 'text'], batchSize: 3 }),
      );
    for (let trial = 0; trial < 3; trial++) {
      const batches = await readArrow();
      assert.deepEqual(
        batches.map((batch) => batch.numRows),
        [3, 1],
      );
      assert.deepEqual(
        batches.flatMap((batch) => Array.from(batch.getChild('id'))),
        [-2_147_483_648, -1, 0, 2_147_483_647],
      );
      assert.deepEqual(
        batches.flatMap((batch) => Array.from(batch.getChild('text'))),
        ['雪', '', null, '雪'],
      );
      ints(batches[0].getChild('id').buffers[1])[0] = 17;
      ints(batches[1].getChild('id').buffers[1])[0] = 18;
    }

    const marker = input.indexOf(Buffer.from([0, 255, 7]));
    assert.ok(marker >= 0);
    input[marker + 1] = 91;
    const replacement = join(directory, 'replacement.orc');
    await fs.writeFile(replacement, input);
    await fs.rename(replacement, path);
    expected[0][2][0][1] = 91;
    assert.deepEqual(await readColumns(), expected);
    assert.deepEqual(await readColumns(), expected);
  },
);

function dictionaryOrc(schema, dictionary, indexes, encoding) {
  const payload = dictionary.map((text) => Buffer.from(text));
  const data = indexes.filter((index) => index !== null);
  const stripes = new OrcProtoWriter()
    .message(2, new OrcProtoWriter().uint(1, Encoding.Direct))
    .message(
      2,
      new OrcProtoWriter().uint(1, encoding).uint(2, dictionary.length),
    );
  function integers(values) {
    if (encoding === Encoding.Dictionary) {
      return orcWriteIntegers(values.map(BigInt), false);
    }
    const chunks = [];
    for (let start = 0; start < values.length; start += 128) {
      const run = values.slice(start, start + 128);
      const packed = Buffer.alloc(Math.ceil((run.length * 3) / 8));
      for (const [index, value] of run.entries()) {
        for (let bit = 0; bit < 3; bit++) {
          const offset = index * 3 + bit;
          if (value & (4 >> bit)) {
            packed[offset >>> 3] |= 128 >> (offset & 7);
          }
        }
      }
      chunks.push(Buffer.of(0x44, run.length - 1), packed);
    }
    return Buffer.concat(chunks);
  }
  const streams = [
    [Stream.Present, orcWriteBits(indexes.map((index) => index !== null))],
    [Stream.Data, integers(data)],
    [Stream.Length, integers(payload.map((value) => value.length))],
    [Stream.DictionaryData, Buffer.concat(payload)],
  ];
  for (const [kind, value] of streams) {
    stripes.message(1, orcWriteStream(kind, 1, value.length));
  }
  const body = Buffer.concat(streams.map(([, value]) => value));
  const stripe = stripes.finish();
  const count = indexes.length;
  const info = new OrcProtoWriter()
    .uint(1, 3)
    .uint(3, body.length)
    .uint(4, stripe.length)
    .uint(5, count);
  const footer = new OrcProtoWriter()
    .uint(1, 3)
    .uint(2, 3 + body.length + stripe.length)
    .message(3, info)
    .uint(6, count);
  for (const column of orcWriteSchema(schema)) {
    footer.message(4, orcTypeMessage(column));
  }
  const tail = footer.finish();
  const postscript = new OrcProtoWriter()
    .uint(1, tail.length)
    .uint(2, 0)
    .packed(4, [0, 12])
    .text(8000, 'ORC')
    .finish();
  return Buffer.concat([
    Buffer.from('ORC'),
    body,
    stripe,
    tail,
    postscript,
    Buffer.of(postscript.length),
  ]);
}

test(
  'ORC dictionary Arrow batches preserve nullable slices and own their buffers',
  async (t) => {
    const directory = await fs.mkdtemp(
      join(tmpdir(), 'iceberg-orc-dictionary-'),
    );
    t.after(() => fs.rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'text', type: 'string', required: false }],
    };
    const dictionary = ['', 'a\0b', '雪', '\ufeffBOM', '🙂'];
    const indexes = Array.from({ length: 1024 }, (_, index) =>
      index % 7 === 3 || (index >= 512 && index < 768)
        ? null
        : index % dictionary.length,
    );
    for (const encoding of [Encoding.Dictionary, Encoding.DictionaryV2]) {
      const path = join(directory, 'data-' + encoding + '.orc');
      await fs.writeFile(
        path,
        dictionaryOrc(schema, dictionary, indexes, encoding),
      );
      const initial = await LocalTable.create(
        join(directory, 'table-' + encoding),
        schema,
        { formatVersion: 2 },
      );
      const table = await initial.appendFiles([
        await initial.describeDataFile(path),
      ]);
      for (const batchSize of [256, 259, 256]) {
        const batches = await Array.fromAsync(scanArrow(table, {
          batchSize,
          arrowStringEncoding: 'utf8',
        }));
        assert.deepEqual(
          batches.flatMap((batch) => Array.from(batch.getChild('text'))),
          indexes.map((index) =>
            index === null ? null : dictionary[index],
          ),
        );
        const first = utf8Buffers(batches[0].getChild('text'));
        const bom = dictionary.length + 3;
        assert.equal(
          Buffer.from(
            first.values.subarray(
              first.valueOffsets[bom],
              first.valueOffsets[bom + 1],
            ),
          ).toString(),
          dictionary[3],
        );
        first.values.fill(0);
        first.valueOffsets.fill(0);
        first.nullBitmap.fill(0);
      }
      const readLimits = { orcDictionaryItems: dictionary.length - 1 };
      const scans = [
        table.scan.bind(table),
        (options) => scanArrow(table, options),
      ];
      for (const scan of scans) {
        await assert.rejects(scan({ readLimits }).next(), {
          icebergCode: 'DATA_SIZE_LIMIT',
          limitName: 'orcDictionaryItems',
          message: /ORC dictionary item count/,
        });
      }
      assert.equal(
        (await Array.fromAsync(table.scan({
          readLimits: { orcDictionaryItems: dictionary.length },
        }))).length,
        indexes.length,
      );
    }
  },
);
