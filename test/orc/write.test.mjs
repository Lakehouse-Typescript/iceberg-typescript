import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeVariant } from '../../dist/entrypoints/variant.js';
import { decodeOrc, decodeOrcFile, orcBufferFile }
  from '../../dist/orc/index.js';
import { OrcFileWriter, encodeOrc } from '../../dist/orc/write/index.js';
import { orcLayout } from '../../dist/orc/read/file-tail.js';
import { Proto, orcDecompress } from '../../dist/orc/wire.js';
import {
  define,
  field,
  properties,
  sorted,
  tableSchema,
} from './write-fixture.mjs';

test('enforces ORC stream limits in buffered reads and before ranges', async (
  t,
) => {
  const schema = define([field(1, 'value', 'binary')]);
  const data = Buffer.alloc(8192, 42);
  const rows = [{ value: data }];
  const options = (codec) => ({ 'write.orc.compression-codec': codec });
  for (const codec of ['none', 'zlib']) {
    const { bytes } = encodeOrc(schema, rows, options(codec));
    const ranges = [];
    const source = {
      size: bytes.length,
      async read(offset, length) {
        ranges.push([offset, offset + length]);
        return bytes.subarray(offset, offset + length);
      },
    };
    const readLimits = { orcDecodedStreamBytes: data.length };
    assert.deepEqual(
      [...decodeOrc(bytes, schema, { readLimits })], rows,
    );
    assert.deepEqual(
      await Array.fromAsync(decodeOrcFile(source, schema, { readLimits })),
      rows,
    );
    const smaller = { readLimits: { orcDecodedStreamBytes: data.length - 1 } };
    const error = { icebergCode: 'DATA_SIZE_LIMIT' };
    assert.throws(() => [...decodeOrc(bytes, schema, smaller)], error);
    ranges.length = 0;
    await assert.rejects(decodeOrcFile(source, schema, smaller).next(), error);
    if (codec === 'none') {
      const start = bytes.indexOf(data);
      assert.ok(start >= 0);
      const end = start + data.length;
      const assertMetadataReads = () => {
        const [tail, ...metadata] = ranges;
        assert.deepEqual(tail, [bytes.length - 256, bytes.length]);
        assert.ok(metadata.length > 0);
        for (const [from, to] of metadata) {
          assert.ok(to <= start || from >= end);
        }
      };
      assertMetadataReads();
      ranges.length = 0;
      await assert.rejects(decodeOrcFile(source, schema, {
        readLimits: { orcStoredStreamBytes: data.length - 1 },
      }).next(), {
        icebergCode: 'DATA_SIZE_LIMIT',
        message: /ORC stored stream size/,
      });
      assertMetadataReads();
    }
  }

  const directory = await mkdtemp(join(tmpdir(), 'iceberg-orc-limits-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const initial = await LocalTable.create(directory, schema, {
    properties: options('none'),
  });
  const table = await initial.append(rows, { format: 'orc' });
  for (let trial = 0; trial < 3; trial++) {
    assert.deepEqual(await Array.fromAsync(table.scan()), rows);
  }
  await assert.rejects(table.scan({
    readLimits: { orcDecodedStreamBytes: data.length - 1 },
  }).next(), { icebergCode: 'DATA_SIZE_LIMIT' });
});

test('splits ORC stripes at the uncompressed stream limit', () => {
  const schema = define([field(1, 'value', 'string')]);
  const rows = Array.from({ length: 3 }, () => ({ value: '雪'.repeat(170) }));
  const properties = {
    'write.orc.compression-codec': 'zlib',
    'write.orc.max-stream-bytes': '1020',
  };
  assert.equal(encodeOrc(schema, rows).splitOffsets.length, 1);

  const { bytes, splitOffsets } = encodeOrc(schema, rows, properties);
  assert.equal(splitOffsets.length, 2);
  assert.deepEqual([...decodeOrc(bytes, schema, {
    readLimits: { orcDecodedStreamBytes: 1020 },
  })], rows);

  const oversized = { value: rows[0].value.repeat(2) + 'x' };
  const writer = new OrcFileWriter(schema, properties);
  const first = writer.append(rows);
  assert.throws(() => writer.append([oversized]), {
    icebergCode: 'DATA_SIZE_LIMIT',
    message: /ORC decoded stream size exceeds the limit/,
  });
  assert.deepEqual([...decodeOrc(
    Buffer.concat([first, writer.finish().bytes]), schema,
  )], rows);

  const increased = encodeOrc(schema, [oversized], {
    ...properties,
    'write.orc.max-stream-bytes': '1021',
  });
  assert.deepEqual([...decodeOrc(increased.bytes, schema, {
    readLimits: { orcDecodedStreamBytes: 1021 },
  })], [oversized]);
});

test('rolls ORC files when their uncompressed footer reaches the limit', async (
  t,
) => {
  const schema = define([field(1, 'value', 'int')]);
  const row = { value: 42 };
  const rows = Array.from({ length: 4 }, () => row);
  const base = {
    'write.orc.compression-codec': 'none',
    'write.orc.stripe-size-bytes': '1',
  };
  const single = encodeOrc(schema, [row], base).bytes;
  const limit = orcLayout(single, single.length).footerLength;
  const properties = { ...base, 'write.orc.max-stream-bytes': String(limit) };
  const writer = new OrcFileWriter(schema, properties);
  const first = writer.append([row]);
  const buffered = writer.bufferedByteLength;
  assert.equal(writer.append([row], 1024n * 1024n), undefined);
  assert.equal(writer.bufferedByteLength, buffered);
  assert.deepEqual([...decodeOrc(
    Buffer.concat([first, writer.finish().bytes]), schema,
  )], [row]);

  const directory = await mkdtemp(join(tmpdir(), 'iceberg-orc-tail-limit-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const initial = await LocalTable.create(directory, schema, { properties });
  const table = await initial.append(rows, {
    format: 'orc',
    maxRowsPerFile: rows.length,
  });
  assert.equal((await table.planFiles()).length, rows.length);
  assert.deepEqual(await Array.fromAsync(table.scan({
    readLimits: { orcDecodedStreamBytes: limit },
  })), rows);
});

test(
  'preserves nullable ORC structs containing only unknown fields inside collections',
  () => {
    const fields = (id) => ({
      type: 'struct',
      fields: [field(id, 'future', 'unknown')],
    });
    const list = {
      type: 'list',
      'element-id': 4,
      'element-required': false,
      element: fields(5),
    };
    const map = {
      type: 'map',
      'key-id': 7,
      key: 'int',
      'value-id': 8,
      'value-required': false,
      value: fields(9),
    };
    const schema = define([
      field(1, 'item', fields(2)),
      field(3, 'items', list),
      field(6, 'entries', map),
    ]);
    const rows = [
      { item: null, items: null, entries: null },
      { item: { future: null }, items: [], entries: new Map() },
      {
        item: { future: null },
        items: [null, { future: null }],
        entries: new Map([
          [1, null],
          [2, { future: null }],
        ]),
      },
    ];
    const { bytes } = encodeOrc(schema, rows);
    const readLimits = { orcCollectionItems: 2 };
    assert.deepEqual([...decodeOrc(bytes, schema, { readLimits })], rows);
    assert.throws(() => [...decodeOrc(bytes, schema, {
      readLimits: { orcCollectionItems: 1 },
    })], {
      icebergCode: 'DATA_SIZE_LIMIT',
      message: /ORC collection item count/,
    });
  },
);

test(
  'writes ORC table files, updates, row deletes, compaction, and partition statistics',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-orc-write-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const large = 9007199254740993n;
    const rows = [
      { id: large, region: 'west', message: 'Köln' },
      { id: large + 1n, region: 'west', message: 'skip position' },
      { id: large + 2n, region: 'west', message: 'skip equality' },
      { id: large + 3n, region: 'west', message: null },
    ];
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'region',
          transform: 'identity',
        },
      ],
    };
    let table = await LocalTable.create(dir, tableSchema, {
      formatVersion: 2,
      properties,
      partitionSpec,
    });
    table = await table.append(
      (async function* () {
        for (const row of rows) {
          yield row;
        }
      })(),
      { maxRowsPerFile: 2 },
    );
    const before = table.metadata['current-snapshot-id'];
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), rows);
    const tasks = await table.planFiles();
    assert.equal(tasks.length, 2);
    assert.ok(
      tasks.every(
        ({ file }) =>
          file.format === 'ORC' &&
          file.splitOffsets[0] === 3n &&
          file.columnSizes.get(1) > 0n,
      ),
    );
    const first = tasks.find(
      ({ file }) =>
        Buffer.from(file.lowerBounds.get(1)).readBigInt64LE() === large,
    );
    table = await table.deletePositions([
      { path: first.file.path, position: 1 },
    ]);
    table = await table.deleteEqual(
      ['id'],
      [{ id: large + 2n, region: 'west' }],
      { partitionSpec: 'current' },
    );
    const deleteFiles = (await table.planFiles())
      .flatMap((task) => task.deletes)
      .map(({ file }) => file);
    assert.equal(new Set(deleteFiles.map((file) => file.path)).size, 2);
    assert.ok(deleteFiles.every((file) => file.format === 'ORC'));
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      rows[0],
      rows[3],
    ]);
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ snapshotId: before }))),
      rows,
    );

    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: large },
      { message: 'updated' },
    );
    const survivors = [{ ...rows[0], message: 'updated' }, rows[3]];
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), survivors);
    const planned = await table.planFiles();
    table = await table.compact({
      paths: planned.map((task) => task.file.path),
      selection: { minInputFiles: 2 },
    });
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), survivors);
    assert.ok(
      (await table.planFiles()).every(({ file }) => file.format === 'ORC'),
    );
    table = await table.writePartitionStatistics({ exact: true });
    assert.match(
      table.metadata['partition-statistics'][0]['statistics-path'],
      /\.orc$/,
    );
    const [stats] = await table.readPartitionStatistics();
    assert.equal(stats.total_record_count, 2n);
    assert.deepEqual(stats.partition, { region: 'west' });
  },
);

function logicalTypeRows() {
  const photo = {
    uri: 'files/a.jpg',
    offset: null,
    size: 2n,
    content_type: 'image/jpeg',
    checksum: null,
    inline: Buffer.of(255, 0),
  };
  const extra = encodeVariant({ name: 'example', count: 7 });
  const rows = [
    {
      id: 9223372036854775807n,
      description: '🍵雪',
      time: -1_999_999_999n,
      price: '-9999999999999999999999999999999999.1234',
      picture: photo,
      extra,
      future: null,
      list: [null, true, false],
      map: new Map([
        ['', null],
        ['z', 9007199254740993n],
      ]),
    },
    {
      id: -9223372036854775808n,
      description: '',
      time: 1730000000000000001n,
      price: '2.0000',
      picture: null,
      extra: null,
      future: null,
      list: [],
      map: new Map(),
    },
    {
      id: 9007199254740992n,
      description: null,
      time: null,
      price: null,
      picture: null,
      extra: null,
      future: null,
      list: null,
      map: null,
    },
  ];
  return { photo, rows };
}

test(
  'writes ORC physical logical types, nested collections and stripe offsets',
  async () => {
    const schema = define([
      field(1, 'id', 'long', true),
      field(2, 'description', 'string'),
      field(3, 'time', 'timestamp_ns'),
      field(4, 'price', 'decimal(38,4)'),
      field(5, 'picture', 'file'),
      field(12, 'extra', 'variant'),
      field(13, 'future', 'unknown'),
      field(14, 'list', {
        type: 'list',
        element: 'boolean',
        'element-id': 15,
        'element-required': false,
      }),
      field(16, 'map', {
        type: 'map',
        key: 'string',
        'key-id': 17,
        value: 'long',
        'value-id': 18,
        'value-required': false,
      }),
    ]);
    const { photo, rows } = logicalTypeRows();
    const canonical = (values) =>
      values.map(({ extra, ...row }) => ({
        ...row,
        extra: extra && {
          metadata: Buffer.from(extra.metadata),
          value: Buffer.from(extra.value),
        },
      }));
    for (const codec of ['none', 'zlib', 'snappy', 'lz4', 'zstd']) {
      const { bytes, splitOffsets } = encodeOrc(schema, rows, {
        'write.orc.compression-codec': codec,
        'write.orc.stripe-size-bytes': '128',
      });
      assert.ok(splitOffsets.length > 1);
      const pos = bytes.length - 1 - bytes.at(-1);
      const ps = new Proto(bytes.subarray(pos, -1));
      const footer = new Proto(
        orcDecompress(
          bytes.subarray(pos - ps.number(1), pos),
          ps.number(2),
          ps.number(3),
        ),
      );
      const attributes = footer
        .messages(4)
        .map(
          (type) =>
            new Map(
              type.messages(7).map((attr) => [attr.text(1), attr.text(2)]),
            ),
        );
      const byId = new Map(
        attributes.map((attr) => [attr.get('iceberg.id'), attr]),
      );
      assert.equal(byId.get('1').get('iceberg.required'), 'true');
      assert.equal(byId.get('3').get('iceberg.timestamp-unit'), 'NANOS');
      assert.equal(byId.get('5').get('iceberg.struct-type'), 'FILE');
      assert.equal(byId.get('12').get('iceberg.struct-type'), 'VARIANT');
      assert.ok(!byId.has('13'));
      assert.deepEqual(
        canonical([...decodeOrc(bytes, schema)]),
        canonical(rows),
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
      const rt = await Array.fromAsync(
        decodeOrcFile(source, schema, { tableLocation: 's3://bundle/table' }),
      );
      assert.deepEqual(
        canonical(rt),
        canonical([
          {
            ...rows[0],
            picture: { ...photo, uri: 's3://bundle/table/files/a.jpg' },
          },
          ...rows.slice(1),
        ]),
      );
    }
  },
);

test('writes negative-scale decimals as scale-zero ORC values', () => {
  const schema = define([
    field(1, 'amount', 'decimal(10,-2)'),
    field(2, 'fee', 'decimal(8,-1)'),
  ]);
  const rows = [
    { amount: '-1E+2', fee: '6E+1' },
    { amount: '123400', fee: null },
    { amount: null, fee: '-50' },
  ];
  const { bytes } = encodeOrc(schema, rows);

  const postscriptOffset = bytes.length - 1 - bytes.at(-1);
  const postscript = new Proto(bytes.subarray(postscriptOffset, -1));
  const footerStart = postscriptOffset - postscript.number(1);
  const footer = new Proto(
    orcDecompress(
      bytes.subarray(footerStart, postscriptOffset),
      postscript.number(2),
      postscript.number(3),
    ),
  );
  const decimalTypes = footer.messages(4).slice(1);
  assert.deepEqual(decimalTypes.map((type) => type.number(5)), [12, 9]);
  assert.ok(
    decimalTypes.every(
      (type) => type.number(1) === 14 && type.number(6) === 0,
    ),
  );

  assert.deepEqual([...decodeOrc(bytes, schema)], [
    { amount: '-1E+2', fee: '6E+1' },
    { amount: '1234E+2', fee: null },
    { amount: null, fee: '-5E+1' },
  ]);
  assert.throws(
    () => encodeOrc(define([field(3, 'tooWide', 'decimal(2,-39)')]), [
      { tooWide: '1E+39' },
    ]),
    {
      icebergCode: 'UNSUPPORTED_FEATURE',
      message: /physical decimal precision exceeds 38/u,
    },
  );
});

test('guards the near-epoch ORC instant range at both timestamp precisions',
  () => {
    for (const [type, firstUnsupported] of [
      ['timestamptz', -999_000n],
      ['timestamptz_ns', -999_000_000n],
    ]) {
      const schema = define([field(1, 'time', type)]);
      for (const time of [firstUnsupported, -1n]) {
        assert.throws(
          () => encodeOrc(schema, [{ time }]),
          /Use Avro or Parquet for these values/,
        );
      }
      const rows = [{ time: firstUnsupported - 1n }, { time: 0n }];
      const { bytes } = encodeOrc(schema, rows);
      assert.deepEqual([...decodeOrc(bytes, schema)], rows);
    }
  },
);

test('round-trips V2 near-epoch timestamp instants in Avro and Parquet',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-epoch-instants-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = define([field(1, 'time', 'timestamptz')]);
    const rows = [-999_001n, -999_000n, -1n, 0n].map((time) => ({ time }));
    for (const format of ['avro', 'parquet']) {
      const initial = await LocalTable.create(join(directory, format), schema, {
        formatVersion: 2,
      });
      const table = await initial.append(rows, { format });
      assert.deepEqual(await Array.fromAsync(table.scan()), rows);
    }
  },
);

test(
  'uses a stripe-local ORC writer timezone for near-epoch wall times',
  () => {
    const schema = define([
      field(1, 'time', 'timestamp_ns'),
      field(2, 'utc', 'timestamptz_ns'),
      field(3, 'nested', {
        type: 'list',
        'element-id': 4,
        'element-required': true,
        element: 'timestamp_ns',
      }),
    ]);
    const background = {
      time: 1730000000000000001n,
      utc: -1_500_000_001n,
      nested: [],
    };
    const nearEpoch = {
      time: -1n,
      utc: -1_500_000_001n,
      nested: [-60_000_000_001n, 59_999_999_999n],
    };
    const writer = new OrcFileWriter(schema, {
      'write.orc.compression-codec': 'none',
    });
    const bytes = Buffer.concat([
      writer.append([background]),
      writer.append([nearEpoch]),
      writer.finish().bytes,
    ]);
    const postscript = bytes.length - 1 - bytes.at(-1);
    const ps = new Proto(bytes.subarray(postscript, -1));
    const footer = new Proto(
      bytes.subarray(postscript - ps.number(1), postscript),
    );
    const zones = footer.messages(3).map((stripe) => {
      const start = stripe.number(1) + stripe.number(2) + stripe.number(3);
      return new Proto(bytes.subarray(start, start + stripe.number(4))).text(3);
    });
    assert.deepEqual(zones, ['UTC', 'GMT-00:02']);
    assert.deepEqual([...decodeOrc(bytes, schema)], [background, nearEpoch]);

    const rows = Array.from({ length: 2879 }, (_, index) => ({
      time: BigInt(index - 1439) * 60_000_000_000n - 1n,
    }));
    const oneField = define([schema.fields[0]]);
    const split = encodeOrc(oneField, rows);
    assert.equal(split.splitOffsets.length, 2);
    assert.deepEqual([...decodeOrc(split.bytes, oneField)], rows);
    const oneRow = [{ ...nearEpoch, nested: rows.map((row) => row.time) }];
    assert.throws(
      () => encodeOrc(schema, oneRow),
      /No fixed ORC writer timezone/,
    );
  },
);

test('prunes TypeScript ORC stripes using integer and date bounds', async () => {
  const schema = define([field(1, 'id', 'long'), field(2, 'day', 'date')]);
  const rows = [{ id: -10n, day: -2 }, { id: 20n, day: 3 }];
  const { bytes, splitOffsets } = encodeOrc(schema, rows, {
    'write.orc.compression-codec': 'none',
    'write.orc.stripe-size-bytes': '1',
  });
  assert.equal(splitOffsets.length, 2);
  for (const [id, value, read] of [
    [1, 20n, (bound) => Buffer.from(bound).readBigInt64LE()],
    [2, 3, (bound) => Buffer.from(bound).readInt32LE()],
  ]) {
    let skipped = 0n;
    const options = {
      orcPruning: {
        fieldIds: new Set([id]),
        mightMatch({ upperBounds }) {
          const upper = upperBounds.get(id);
          return upper === undefined || read(upper) >= value;
        },
        onSkip(rows) {
          skipped += rows;
        },
      },
    };
    assert.deepEqual([...decodeOrc(bytes, schema, options)], [rows[1]]);
    assert.equal(skipped, 1n);
    skipped = 0n;
    assert.deepEqual(
      await Array.fromAsync(
        decodeOrcFile(orcBufferFile(bytes), schema, options),
      ),
      [rows[1]],
    );
    assert.equal(skipped, 1n);
  }
});
