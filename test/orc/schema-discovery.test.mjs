import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeOrcBatches,
  decodeOrcFileBatches,
  orcBufferFile,
} from '../../dist/orc/index.js';
import { OrcKind, Stream } from '../../dist/orc/schema.js';

const empty = { 'schema-id': 0, type: 'struct', fields: [] };

function varint(value) {
  const bytes = [];
  while (value >= 128) {
    bytes.push((value % 128) + 128);
    value = Math.floor(value / 128);
  }
  bytes.push(value);
  return Buffer.from(bytes);
}

const uint = (id, value) => Buffer.concat([varint(id * 8), varint(value)]);
const message = (id, value) =>
  Buffer.concat([varint(id * 8 + 2), varint(value.length), value]);
const text = (id, value) => message(id, Buffer.from(value));

function orcType(kind, { children = [], names = [], attrs = {} } = {}) {
  return Buffer.concat([
    uint(1, kind),
    ...children.map((child) => uint(2, child)),
    ...names.map((name) => text(3, name)),
    ...Object.entries(attrs).map(([key, value]) =>
      message(7, Buffer.concat([text(1, key), text(2, value)])),
    ),
  ]);
}

function emptyOrc(types, encryption) {
  const footer = Buffer.concat([
    uint(1, 3),
    ...types.map((type) => message(4, type)),
    ...(encryption ? [message(10, encryption)] : []),
  ]);
  const postscript = Buffer.concat([
    uint(1, footer.length),
    uint(2, 0),
    uint(4, 0),
    uint(4, 12),
    text(8000, 'ORC'),
  ]);
  return Buffer.concat([
    Buffer.from('ORC'),
    footer,
    postscript,
    Buffer.of(postscript.length),
  ]);
}

function schemaFile(physical) {
  const attrs = (id, data = {}) => ({
    ...data,
    ...(physical && { 'iceberg.id': String(id) }),
  });
  const encryption = physical
    ? Buffer.concat([
        message(2, Buffer.concat([text(1, 'columns'), uint(2, 1), uint(3, 1)])),
        message(3, Buffer.concat([uint(1, 1), uint(2, 0)])),
      ])
    : undefined;
  return emptyOrc(
    [
      orcType(OrcKind.Struct, {
        children: [1, 5, 7, 10],
        names: ['prior.group', 'items', 'lookup', 'payload'],
      }),
      orcType(OrcKind.Struct, {
        children: [2, 3, 4],
        names: ['old_key', 'clock', 'when'],
        attrs: attrs(10),
      }),
      orcType(OrcKind.Binary, {
        attrs: attrs(11, {
          'iceberg.binary-type': 'UUID',
          'iceberg.required': 'true',
        }),
      }),
      orcType(OrcKind.Long, {
        attrs: attrs(12, { 'iceberg.long-type': 'TIME' }),
      }),
      orcType(OrcKind.TimestampInstant, {
        attrs: attrs(13, { 'iceberg.timestamp-unit': 'NANOS' }),
      }),
      orcType(OrcKind.List, { children: [6], attrs: attrs(20) }),
      orcType(OrcKind.Int, { attrs: attrs(21) }),
      orcType(OrcKind.Map, { children: [8, 9], attrs: attrs(30) }),
      orcType(OrcKind.String, { attrs: attrs(31) }),
      orcType(OrcKind.Long, { attrs: attrs(32) }),
      orcType(OrcKind.Struct, {
        children: [11, 12],
        names: ['metadata', 'value'],
        attrs: attrs(40, { 'iceberg.struct-type': 'VARIANT' }),
      }),
      orcType(OrcKind.Binary),
      orcType(OrcKind.Binary),
    ],
    encryption,
  );
}

const mapping = [
  {
    names: ['renamed_group', 'prior.group'],
    'field-id': 10,
    fields: [
      { names: ['key', 'old_key'], 'field-id': 11 },
      { names: ['clock'], 'field-id': 12 },
      { names: ['when'], 'field-id': 13 },
    ],
  },
  {
    names: ['items'],
    'field-id': 20,
    fields: [{ names: ['element'], 'field-id': 21 }],
  },
  {
    names: ['lookup'],
    'field-id': 30,
    fields: [
      { names: ['key'], 'field-id': 31 },
      { names: ['value'], 'field-id': 32 },
    ],
  },
  {
    names: ['payload'],
    'field-id': 40,
    fields: [{ names: ['value'], 'field-id': 41 }],
  },
];

for (const physical of [false, true]) {
  test(`discovers primitive ORC schema paths from ${physical ? 'stored IDs'
    : 'name mapping'}`, async () => {
    const bytes = schemaFile(physical);
    let calls = 0;
    const options = {
      nameMapping: physical
        ? [{ names: ['prior.group'], 'field-id': 99 }]
        : mapping,
      orc: {
        keyProvider() {
          assert.fail('Schema discovery should use the public ORC footer');
        },
      },
      resolveSchema(storedType, path) {
        calls++;
        assert.equal(storedType([10, 11]), 'uuid');
        assert.equal(storedType([10, 12]), 'time');
        assert.equal(storedType([10, 13]), 'timestamptz_ns');
        const parent = {
          name: 'prior.group',
          id: 10,
          required: false,
          type: { type: 'struct', fields: [] },
        };
        assert.deepEqual(path(11), [
          parent,
          { name: 'old_key', id: 11, required: true, type: 'uuid' },
        ]);
        assert.deepEqual(path(12), [
          parent,
          { name: 'clock', id: 12, required: false, type: 'time' },
        ]);
        assert.deepEqual(path(13), [
          parent,
          { name: 'when', id: 13, required: false, type: 'timestamptz_ns' },
        ]);
        for (const id of [10, 20, 21, 30, 31, 32, 40, 41, 99]) {
          assert.equal(path(id), undefined);
        }
        return null;
      },
    };
    assert.deepEqual([...decodeOrcBatches(bytes, empty, options)], []);
    assert.deepEqual(
      await Array.fromAsync(
        decodeOrcFileBatches(orcBufferFile(bytes), empty, options),
      ),
      [],
    );
    assert.equal(calls, 2);
  });
}

test('rejects ambiguous ORC field IDs when recovering a primitive path', () => {
  const bytes = emptyOrc([
    orcType(OrcKind.Struct, { children: [1, 2], names: ['first', 'second'] }),
    orcType(OrcKind.Int, { attrs: { 'iceberg.id': '1' } }),
    orcType(OrcKind.Int, { attrs: { 'iceberg.id': '1' } }),
  ]);
  assert.throws(
    () =>
      decodeOrcBatches(bytes, empty, {
        resolveSchema(_type, path) {
          path(1);
          return null;
        },
      }),
    /Duplicate stored ORC field ID 1/,
  );
});

test('streams an unindexed ORC stripe above ten million rows', async () => {
  const count = 10_000_001;
  const fullRuns = Math.floor((count - 1) / 8 / 130);
  const remainder = (count - 1) / 8 - fullRuns * 130;
  const data = Buffer.concat([
    Buffer.alloc(fullRuns * 2, Buffer.of(127, 255)),
    Buffer.of(remainder - 3, 255, 255, 0),
  ]);
  const stripeFooter = Buffer.concat([
    message(1, Buffer.concat([
      uint(1, Stream.Data), uint(2, 1), uint(3, data.length),
    ])),
    message(2, uint(1, 0)),
    message(2, uint(1, 0)),
  ]);
  const footer = Buffer.concat([
    message(3, Buffer.concat([
      uint(1, 3), uint(3, data.length), uint(4, stripeFooter.length),
      uint(5, count),
    ])),
    message(4, orcType(OrcKind.Struct, { children: [1], names: ['flag'] })),
    message(4, orcType(OrcKind.Boolean, { attrs: { 'iceberg.id': '1' } })),
    uint(6, count),
  ]);
  const postscript = Buffer.concat([
    uint(1, footer.length), uint(2, 0), uint(4, 0), uint(4, 12),
  ]);
  const bytes = Buffer.concat([
    Buffer.from('ORC'), data, stripeFooter, footer, postscript,
    Buffer.of(postscript.length),
  ]);
  const schema = {
    ...empty,
    fields: [{ id: 1, name: 'flag', required: true, type: 'boolean' }],
  };
  for (const batches of [
    decodeOrcBatches(bytes, schema),
    decodeOrcFileBatches(orcBufferFile(bytes), schema),
  ]) {
    let total = 0;
    for await (const batch of batches) {
      assert.ok(batch.rowCount <= 65_536);
      const end = total + batch.rowCount;
      const output = [];
      assert.equal(batch.readRows()(output, batch.rowCount), true);
      assert.equal(output[0].flag, true);
      assert.equal(output.at(-1).flag, end !== count);
      total = end;
    }
    assert.equal(total, count);
  }
});

test('rejects malformed ORC type layouts before reading stripes', async () => {
  const struct = (children, names) => orcType(OrcKind.Struct, {
    children, names,
  });
  const invalid = [
    [
      struct([1, 3], ['a', 'b']),
      orcType(OrcKind.List, { children: [2] }),
      orcType(OrcKind.Int),
      orcType(OrcKind.List, { children: [2] }),
    ],
    [struct([1], ['a']), orcType(OrcKind.List)],
    [struct([], []), orcType(OrcKind.Int)],
    [
      struct([1], ['payload']),
      orcType(OrcKind.Struct, {
        children: [2, 3],
        names: ['metadata', 'value'],
        attrs: { 'iceberg.struct-type': 'VARIANT' },
      }),
      orcType(OrcKind.String),
      orcType(OrcKind.Binary),
    ],
  ];
  for (const types of invalid) {
    const bytes = emptyOrc(types);
    assert.throws(() => decodeOrcBatches(bytes, empty), {
      icebergCode: 'CORRUPT_DATA',
    });
    await assert.rejects(
      Array.fromAsync(decodeOrcFileBatches(orcBufferFile(bytes), empty)),
      { icebergCode: 'CORRUPT_DATA' },
    );
  }
});

test('checks ORC FILE child types by ID and defaults untagged timestamps', async () => {
  const files = emptyOrc([
    orcType(OrcKind.Struct, { children: [1], names: ['picture'] }),
    orcType(OrcKind.Struct, {
      children: [2], names: ['renamed_size'],
      attrs: { 'iceberg.id': '1', 'iceberg.struct-type': 'FILE' },
    }),
    orcType(OrcKind.Date, { attrs: { 'iceberg.id': '4' } }),
  ]);
  const timestamps = emptyOrc([
    orcType(OrcKind.Struct, { children: [1], names: ['when'] }),
    orcType(OrcKind.Timestamp, { attrs: { 'iceberg.id': '1' } }),
  ]);
  const schema = (name, type) => ({
    ...empty, fields: [{ name, id: 1, type, required: false }],
  });
  const micros = schema('when', 'timestamp');
  assert.deepEqual([...decodeOrcBatches(timestamps, micros)], []);
  for (const [bytes, requested, error] of [
    [files, schema('picture', 'file'), /picture\.size.*date.*long/],
    [timestamps, schema('when', 'timestamp_ns'), /timestamp.*timestamp_ns/],
  ]) {
    assert.throws(() => decodeOrcBatches(bytes, requested), error);
    await assert.rejects(
      Array.fromAsync(decodeOrcFileBatches(orcBufferFile(bytes), requested)),
      error,
    );
  }
});
