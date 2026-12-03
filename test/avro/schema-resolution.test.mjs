import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  avroNode,
  compile,
  decodeAvro,
  decodeAvroFile,
  decodeRows,
  encodeAvro,
  encodeRows,
} from '../../dist/avro/index.js';
import {
  AvroCursor, AvroWriter, readAvroCollection,
} from '../../dist/avro/records/datum.js';
import { schema } from './range-fixture.mjs';

test('Avro arrays read byte-sized blocks and resolve projected records', () => {
  const items = { type: 'array', items: 'int' };
  const writer = compile({
    type: 'record',
    name: 'row',
    fields: [{ name: 'items', type: items }, { name: 'id', type: 'int' }],
  });
  const reader = compile({
    type: 'record',
    name: 'row',
    fields: [{ name: 'id', type: 'int' }],
  });
  const record = Buffer.from([3, 4, 2, 4, 0, 14]);
  assert.deepEqual(writer.fromBuffer(record).items, [1, 2]);
  assert.equal(reader.fromBuffer(record, reader.createResolver(writer)).id, 7);
});

test('Avro reads either nullable union order and checks branch indexes', () => {
  for (const schema of [['null', 'long'], ['long', 'null']]) {
    const type = compile(schema);
    for (const value of [null, 42n]) {
      assert.equal(type.fromBuffer(type.toBuffer(value)), value);
    }
    for (const encodedIndex of [1, 4]) {
      assert.throws(
        () => type.fromBuffer(Buffer.from([encodedIndex])),
        { icebergCode: 'CORRUPT_DATA', message: 'Invalid Avro union index' },
      );
    }
  }
});

test('Avro rejects collections outside the budget before reading items', () => {
  const count = compile('long');
  const cursor = new AvroCursor(count.toBuffer(1_000_001n));
  assert.throws(
    () => readAvroCollection(cursor, () => assert.fail('read an item')),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
});

test('Avro charges nested and defaulted collections when writing', () => {
  const child = { type: 'array', items: 'int' };
  const type = compile({
    type: 'record',
    name: 'row',
    fields: [
      { name: 'items', type: child },
      {
        name: 'lookup',
        type: ['null', { type: 'map', values: child }],
        default: { a: [1, 2] },
      },
    ],
  });
  const row = { items: [3] };
  const bytes = type.toBuffer(row, 4);
  assert.deepEqual(type.toBuffer(row, 5), bytes);
  assert.deepEqual(type.fromBuffer(bytes).lookup, { a: [1, 2] });
  assert.throws(() => type.toBuffer(row, 3), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  const large = compile({ type: 'array', items: 'null' });
  const count = 1_000_001;
  const items = Array(count).fill(null);
  assert.throws(() => large.toBuffer(items), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  const oversized = large.toBuffer(items, count);
  assert.throws(() => large.fromBuffer(oversized), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  const decoded = large.decode(oversized, 0, undefined, count);
  assert.equal(decoded.value.length, count);

  const wide = 2 ** 31;
  const writer = new AvroWriter(wide);
  writer.collectionCount(wide);
  const cursor = new AvroCursor(writer.finish());
  assert.equal(cursor.collectionBlockCount(), BigInt(wide));
});

test('Avro limits collections in standalone and table writes', async (t) => {
  const definition = {
    type: 'struct',
    'schema-id': 0,
    fields: [{
      id: 1, name: 'groups', required: true,
      type: {
        type: 'map', 'key-id': 2, key: 'string', 'value-id': 3,
        'value-required': true,
        value: {
          type: 'list', 'element-id': 4, element: 'int',
          'element-required': true,
        },
      },
    }],
  };
  const row = { groups: new Map([['first', [1, 2]]]) };
  const input = [row, row];
  const property = 'write.avro.max-collection-items';
  const write = (maxCollectionItems) =>
    encodeRows(definition, input, undefined, undefined, { maxCollectionItems });
  assert.throws(() => write(2), { icebergCode: 'DATA_SIZE_LIMIT' });
  assert.throws(() => write(0), { icebergCode: 'INVALID_ARGUMENT' });
  const file = decodeAvro(write(3), { readLimits: { avroCollectionItems: 3 } });
  assert.deepEqual([...decodeRows(file, definition)], input);

  const path = await mkdtemp(join(tmpdir(), 'iceberg-avro-write-limit-'));
  t.after(() => rm(path, { force: true, recursive: true }));
  let table = await LocalTable.create(path, definition, {
    properties: { 'write.format.default': 'avro', [property]: '2' },
  });
  await assert.rejects(table.append(input), { icebergCode: 'DATA_SIZE_LIMIT' });
  assert.deepEqual(await Array.fromAsync(table.scan()), []);
  table = await table.updateProperties({ [property]: '3' });
  table = await table.append(input);
  assert.deepEqual(await Array.fromAsync(table.scan()), input);
});

test(
  'checks Iceberg annotations on the Avro container schema before decoding rows',
  () => {
    const metadata = compile({ type: 'map', values: 'bytes' });
    const writer = {
      type: 'record',
      name: 'example',
      fields: [{ name: 'id', type: 'long', 'field-id': '1' }],
    };
    const bytes = Buffer.concat([
      Buffer.from([0x4f, 0x62, 0x6a, 1]),
      metadata.toBuffer({ 'avro.schema': Buffer.from(JSON.stringify(writer)) }),
      Buffer.alloc(16),
    ]);
    assert.throws(() => decodeAvro(bytes), /Avro field ID/);
    writer.fields[0]['field-id'] = 1;
    writer.fields[0].type = ['null', ['null', 'long']];
    assert.throws(() => encodeAvro(writer, []), /cannot contain another union/);
  },
);

test(
  'preserves an Avro record field named __proto__ as an own property',
  async (t) => {
    const details = {
      id: 2,
      name: 'details',
      required: true,
      type: {
        type: 'struct',
        fields: [
          { id: 3, name: '__proto__', type: 'string', required: true },
          { id: 4, name: 'amount', type: 'decimal(9,2)', required: true },
        ],
      },
    };
    const declared = { ...schema, fields: [schema.fields[0], details] };
    const expected = [
      { id: 1n, details: { ['__proto__']: 'literal field', amount: '123.45' } },
    ];
    const bytes = encodeRows(declared, expected);
    const container = decodeAvro(bytes);
    assert.deepEqual(
      avroNode(container.schema.fields[1].type).fields.map(
        (field) => field.name,
      ),
      ['__proto__', 'amount'],
    );
    const [raw] = [...container.records];
    assert.ok(Object.hasOwn(raw.details, '__proto__'));
    assert.equal(raw.details.__proto__, 'literal field');
    assert.deepEqual([...decodeRows(container, declared)], expected);
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    assert.deepEqual(
      await Array.fromAsync(decodeAvroFile(source, declared)),
      expected,
    );
    const selection = { ...declared, fields: [details] };
    assert.deepEqual(await Array.fromAsync(decodeAvroFile(source, selection)), [
      { details: expected[0].details },
    ]);

    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-avro-record-name-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const table = await (
      await LocalTable.create(directory, declared, { formatVersion: 2 })
    ).append(expected, { format: 'avro' });
    assert.deepEqual(await Array.fromAsync(table.scan()), expected);
  },
);

test(
  'resolves named Avro types within each record and collection namespace',
  async () => {
    const struct = (name, id, scale, fields = []) => ({
      name,
      'field-id': id,
      type: {
        type: 'record',
        name: 'AmountGroup',
        namespace: name,
        fields: [
          {
            name: 'first',
            'field-id': id + 1,
            type: {
              type: 'fixed',
              name: 'Amount',
              size: 4,
              logicalType: 'decimal',
              precision: 9,
              scale,
            },
          },
          { name: 'second', 'field-id': id + 2, type: ['null', 'Amount'] },
          ...fields,
        ],
      },
    });
    const writer = {
      type: 'record',
      name: 'rows',
      fields: [
        struct('left', 1, 2, [
          {
            name: 'items',
            'field-id': 7,
            type: { type: 'array', 'element-id': 8, items: 'Amount' },
          },
          {
            name: 'lookup',
            'field-id': 9,
            type: {
              type: 'map',
              'key-id': 10,
              'value-id': 11,
              values: 'Amount',
            },
          },
          {
            name: 'pairs',
            'field-id': 12,
            type: {
              type: 'array',
              logicalType: 'map',
              items: {
                type: 'record',
                name: 'Pair',
                fields: [
                  { name: 'key', 'field-id': 13, type: 'int' },
                  { name: 'value', 'field-id': 14, type: 'Amount' },
                ],
              },
            },
          },
        ]),
        struct('right', 4, 3),
      ],
    };
    const decimal2 = 'decimal(9,2)';
    const decimal3 = 'decimal(9,3)';
    const field = (id, name, type, required = true) => ({
      id,
      name,
      type,
      required,
    });
    const declared = {
      ...schema,
      fields: [
        field(1, 'left', {
          type: 'struct',
          fields: [
            field(2, 'first', decimal2),
            field(3, 'second', decimal2, false),
            field(7, 'items', {
              type: 'list',
              'element-id': 8,
              element: decimal2,
              'element-required': true,
            }),
            field(9, 'lookup', {
              type: 'map',
              'key-id': 10,
              key: 'string',
              'value-id': 11,
              value: decimal2,
              'value-required': true,
            }),
            field(12, 'pairs', {
              type: 'map',
              'key-id': 13,
              key: 'int',
              'value-id': 14,
              value: decimal2,
              'value-required': true,
            }),
          ],
        }),
        field(4, 'right', {
          type: 'struct',
          fields: [
            field(5, 'first', decimal3),
            field(6, 'second', decimal3, false),
          ],
        }),
      ],
    };
    const amount = Buffer.from([0, 0, 0x30, 0x39]);
    const bytes = encodeAvro(writer, [
      {
        left: {
          first: amount,
          second: amount,
          items: [amount],
          lookup: { a: amount },
          pairs: [{ key: 1, value: amount }],
        },
        right: { first: amount, second: amount },
      },
    ]);
    const expected = [
      {
        left: {
          first: '123.45',
          second: '123.45',
          items: ['123.45'],
          lookup: new Map([['a', '123.45']]),
          pairs: new Map([[1, '123.45']]),
        },
        right: { first: '12.345', second: '12.345' },
      },
    ];
    assert.deepEqual([...decodeRows(decodeAvro(bytes), declared)], expected);
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    assert.deepEqual(
      await Array.fromAsync(
        decodeAvroFile(source, declared, {
          resolveSchema(storedType, storedFieldPath) {
            assert.equal(storedType([1, 3]), decimal2);
            assert.equal(storedFieldPath(6)?.at(-1)?.type, decimal3);
            return declared;
          },
        }),
      ),
      expected,
    );
  },
);

test(
  'uses the Avro record fullname for nested definitions even when a namespace is present',
  async () => {
    const writer = {
      type: 'record',
      name: 'actual.Rows',
      fields: [
        {
          name: 'defined',
          'field-id': 1,
          type: {
            type: 'fixed',
            name: 'Amount',
            size: 4,
            logicalType: 'decimal',
            precision: 9,
            scale: 2,
          },
        },
        { name: 'qualified', 'field-id': 2, type: 'actual.Amount' },
        { name: 'relative', 'field-id': 3, type: 'Amount' },
      ],
    };
    const declared = {
      ...schema,
      fields: writer.fields.map((field) => ({
        id: field['field-id'],
        name: field.name,
        type: 'decimal(9,2)',
        required: true,
      })),
    };
    const raw = {
      defined: Buffer.from([0, 0, 0x30, 0x39]),
      qualified: Buffer.from([0xff, 0xff, 0xff, 0xfe]),
      relative: Buffer.from([0, 0, 0, 1]),
    };
    const expected = [
      { defined: '123.45', qualified: '-0.02', relative: '0.01' },
    ];
    const canonical = encodeAvro(writer, [raw]);
    const metadata = compile({ type: 'map', values: 'bytes' });
    const header = metadata.decode(canonical, 4);
    for (const namespace of ['unused', '']) {
      const withNamespace = { ...writer, namespace };
      const file = Buffer.concat([
        canonical.subarray(0, 4),
        metadata.toBuffer({
          ...header.value,
          'avro.schema': Buffer.from(JSON.stringify(withNamespace)),
        }),
        canonical.subarray(header.offset),
      ]);
      for (const bytes of [file, encodeAvro(withNamespace, [raw])]) {
        const container = decodeAvro(bytes);
        assert.deepEqual(container.schema, withNamespace);
        assert.deepEqual([...decodeRows(container, declared)], expected);
        const source = {
          size: bytes.length,
          async read(offset, length) {
            return bytes.subarray(offset, offset + length);
          },
        };
        assert.deepEqual(
          await Array.fromAsync(decodeAvroFile(source, declared)),
          expected,
        );
      }
    }
  },
);

test(
  'reads and writes Avro named fixed types that share names with inherited object properties',
  async () => {
    const declared = {
      ...schema,
      fields: [
        { id: 1, name: 'defined', type: 'decimal(9,2)', required: true },
        { id: 2, name: 'reference', type: 'decimal(9,2)', required: true },
      ],
    };
    const writer = (name) => ({
      type: 'record',
      name: 'AmountPair',
      fields: [
        {
          name: 'defined',
          'field-id': 1,
          type: {
            type: 'fixed',
            name,
            size: 4,
            logicalType: 'decimal',
            precision: 9,
            scale: 2,
          },
        },
        { name: 'reference', 'field-id': 2, type: name },
      ],
    });
    const raw = {
      defined: Buffer.from([0, 0, 0x30, 0x39]),
      reference: Buffer.from([0xff, 0xff, 0xff, 0xfe]),
    };
    const canonical = encodeAvro(writer('Amount'), [raw]);
    const metadata = compile({ type: 'map', values: 'bytes' });
    const header = metadata.decode(canonical, 4);
    const expected = [{ defined: '123.45', reference: '-0.02' }];
    for (const name of ['constructor', 'toString', '__proto__']) {
      const physical = writer(name);
      const file = Buffer.concat([
        canonical.subarray(0, 4),
        metadata.toBuffer({
          ...header.value,
          'avro.schema': Buffer.from(JSON.stringify(physical)),
        }),
        canonical.subarray(header.offset),
      ]);
      for (const bytes of [file, encodeAvro(physical, [raw])]) {
        const container = decodeAvro(bytes);
        assert.deepEqual(container.schema, physical);
        assert.deepEqual([...decodeRows(container, declared)], expected);
        const source = {
          size: bytes.length,
          async read(offset, length) {
            return bytes.subarray(offset, offset + length);
          },
        };
        assert.deepEqual(
          await Array.fromAsync(decodeAvroFile(source, declared)),
          expected,
        );
      }
      physical.fields.push({
        ...physical.fields[0],
        name: 'duplicate',
        'field-id': 3,
      });
      assert.throws(() => compile(physical), /duplicate type name/);
    }
  },
);

test(
  'projects an Avro field whose named type is declared by an omitted field',
  async () => {
    const writer = {
      type: 'record',
      name: 'keys',
      fields: [
        {
          name: 'first',
          type: { type: 'fixed', name: 'key', size: 2 },
          'field-id': 1,
        },
        { name: 'second', type: 'key', 'field-id': 2 },
      ],
    };
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 2, name: 'second', type: 'fixed[2]', required: true }],
    };
    const second = Buffer.from([10, 20]);
    const bytes = encodeAvro(writer, [{ first: Buffer.from([1, 2]), second }]);
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    assert.deepEqual(await Array.fromAsync(decodeAvroFile(source, schema)), [
      { second },
    ]);
  },
);

test('raw Avro containers have separate record constructors', () => {
  const writer = {
    type: 'record',
    name: 'items',
    fields: [{ name: 'id', type: 'long', 'field-id': 1 }],
  };
  const bytes = encodeAvro(writer, [{ id: 1n }]);
  const [first] = decodeAvro(bytes).records;
  const [second] = decodeAvro(bytes).records;
  assert.notEqual(Object.getPrototypeOf(first), Object.getPrototypeOf(second));
  assert.equal(first.id, second.id);
});

test('encodes the Avro binary example and both signed long limits', () => {
  const type = compile({
    type: 'record',
    name: 'example',
    fields: [
      { name: 'a', type: 'long' },
      { name: 'b', type: 'string' },
    ],
  });
  const bytes = Buffer.from('3606666f6f', 'hex');
  assert.deepEqual(type.toBuffer({ a: 27n, b: 'foo' }), bytes);
  assert.deepEqual({ ...type.fromBuffer(bytes) }, { a: 27n, b: 'foo' });

  const long = compile('long');
  for (const [value, hex] of [
    [-9223372036854775808n, 'ffffffffffffffffff01'],
    [9223372036854775807n, 'feffffffffffffffff01'],
  ]) {
    const wire = Buffer.from(hex, 'hex');
    assert.deepEqual(long.toBuffer(value), wire);
    assert.equal(long.fromBuffer(wire), value);
    assert.equal(long.decode(wire.subarray(0, 9)).offset, -1);
  }
});

test('resolves recursive aliases and chooses a matching default', () => {
  const writer = compile({
    type: 'record',
    name: 'old.Node',
    fields: [
      { name: 'id', type: 'int' },
      { name: 'next', type: ['null', 'Node'] },
    ],
  });
  const reader = compile({
    type: 'record',
    name: 'current.Link',
    aliases: ['old.Node'],
    fields: [
      { name: 'value', aliases: ['id'], type: 'long' },
      { name: 'next', type: ['null', 'Link'] },
      { name: 'weight', type: ['int', 'double'], default: 1.5 },
    ],
  });
  const bytes = writer.toBuffer({ id: 11, next: { id: 12, next: null } });
  const row = reader.fromBuffer(bytes, reader.createResolver(writer));
  assert.equal(row.value, 11n);
  assert.equal(row.next.value, 12n);
  assert.equal(row.next.next, null);
  assert.equal(row.weight.double, 1.5);
  assert.equal(row.next.weight.unwrap(), 1.5);
});

const projectedId = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

function rangeFile(bytes) {
  return {
    size: bytes.length,
    read: async (offset, length) => bytes.subarray(offset, offset + length),
  };
}

test('Iceberg Avro rejects ambiguous field IDs and multi-value unions', async () => {
  for (const [type, otherId, message] of [
    ['int', 1, /Duplicate Avro field ID 1/],
    [['int', 'long'], 2, /Iceberg Avro unions must contain null and one type/],
  ]) {
    const bytes = encodeAvro({
      type: 'record',
      name: 'row',
      fields: [
        { name: 'id', type: 'int', 'field-id': 1 },
        { name: 'other', type, 'field-id': otherId },
      ],
    }, [{ id: 1, other: 2 }]);
    const container = decodeAvro(bytes);
    assert.equal([...container.records][0].id, 1);
    assert.throws(() => decodeRows(container, projectedId), message);
    await assert.rejects(
      Array.fromAsync(decodeAvroFile(rangeFile(bytes), projectedId)),
      message,
    );
  }
});

test('Avro projections count nested collections in skipped sized blocks', async () => {
  const writer = {
    type: 'record',
    name: 'row',
    fields: [
      { name: 'id', type: 'int', 'field-id': 1 },
      {
        name: 'nested',
        'field-id': 2,
        type: {
          type: 'array',
          'element-id': 3,
          items: { type: 'array', 'element-id': 4, items: 'int' },
        },
      },
    ],
  };
  const header = encodeAvro(writer, [], {}, 'null');
  const sync = header.subarray(-16);
  // The outer block carries a byte size and contains one two-item list.
  const payload = Buffer.from([2, 1, 8, 4, 2, 4, 0, 0]);
  const prefix = Buffer.from([2, payload.length * 2]);
  const bytes = Buffer.concat([header, prefix, payload, sync]);
  const read = (avroCollectionItems) => Array.fromAsync(
    decodeAvroFile(rangeFile(bytes), projectedId, {
      readLimits: { avroCollectionItems },
    }),
  );
  await assert.rejects(read(2), { icebergCode: 'DATA_SIZE_LIMIT' });
  assert.deepEqual(await read(3), [{ id: 1 }]);
});

test('Iceberg Avro reads the physical type for invalid logical annotations', async () => {
  for (const type of [
    { type: 'int', logicalType: 'decimal', precision: 4, scale: 2 },
    { type: 'int', logicalType: 'local-timestamp-millis' },
  ]) {
    const bytes = encodeAvro({
      type: 'record',
      name: 'row',
      fields: [{ name: 'id', type, 'field-id': 1 }],
    }, [{ id: 42 }]);
    assert.deepEqual([...decodeRows(decodeAvro(bytes), projectedId)], [
      { id: 42 },
    ]);
    assert.deepEqual(
      await Array.fromAsync(decodeAvroFile(rangeFile(bytes), projectedId)),
      [{ id: 42 }],
    );
  }
});
