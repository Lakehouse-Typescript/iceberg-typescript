import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  avroNode,
  avroPrimitiveType,
  compile,
  decodeAvro,
  decodeAvroFile,
  decodeRows,
  encodeAvro,
  encodeRows,
} from '../../dist/avro/index.js';
import { schema } from './range-fixture.mjs';

test('Avro projection reads unsupported annotations using the underlying type', async () => {
  const writer = {
    type: 'record',
    name: 'annotated_row',
    logicalType: 'custom-record',
    fields: [
      {
        name: 'count', 'field-id': 1,
        type: { type: 'int', logicalType: 'custom-counter' },
      },
      {
        name: 'clock', 'field-id': 2,
        type: { type: 'int', logicalType: 'time-millis' },
      },
      {
        name: 'identifier', 'field-id': 3,
        type: { type: 'string', logicalType: 'uuid' },
      },
    ],
  };
  const declared = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'count', type: 'long', required: true },
      { id: 2, name: 'clock', type: 'int', required: true },
      { id: 3, name: 'identifier', type: 'string', required: true },
    ],
  };
  const row = {
    count: 42, clock: 123, identifier: '123e4567-e89b-12d3-a456-426614174000',
  };
  const bytes = encodeAvro(writer, [row]);
  const source = {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
  const options = {
    resolveSchema(storedType, storedFieldPath) {
      assert.equal(storedType([1]), 'int');
      assert.equal(storedFieldPath(1)?.[0].type, 'int');
      return declared;
    },
  };
  const expected = [{ ...row, count: 42n }];
  assert.deepEqual(
    [...decodeRows(decodeAvro(bytes), declared, options)], expected,
  );
  assert.deepEqual(
    await Array.fromAsync(decodeAvroFile(source, declared, options)), expected,
  );
  assert.throws(
    () => decodeRows(decodeAvro(bytes), {
      ...declared,
      fields: [{ ...declared.fields[0], type: 'boolean' }],
    }),
    /is int and cannot be read as boolean/,
  );
});

test(
  'reads an Avro decimal with its scale omitted and promotes its precision',
  async () => {
    const writer = {
      type: 'record',
      name: 'rows',
      fields: [
        {
          name: 'stored',
          'field-id': 1,
          type: {
            type: 'fixed',
            name: 'decimal4',
            size: 4,
            logicalType: 'decimal',
            precision: 9,
          },
        },
      ],
    };
    const declared = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'promoted', type: 'decimal(12, 0)', required: true },
      ],
    };
    const bytes = encodeAvro(writer, [
      { stored: Buffer.from([0xff, 0xff, 0xff, 0xfe]) },
    ]);
    const options = {
      resolveSchema(storedType) {
        assert.equal(storedType([1]), 'decimal(9,0)');
        return declared;
      },
    };
    const expected = [{ promoted: '-2' }];
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    assert.deepEqual(
      [...decodeRows(decodeAvro(bytes), declared, options)],
      expected,
    );
    assert.deepEqual(
      await Array.fromAsync(decodeAvroFile(source, declared, options)),
      expected,
    );
  },
);

test(
  'reads temporal values from Avro 1.12 schemas with defaults in later union branches',
  async () => {
    const clock = { type: 'long', logicalType: 'time-micros' };
    const timestamp = {
      type: 'long',
      logicalType: 'timestamp-nanos',
      'adjust-to-utc': false,
    };
    const writer = {
      type: 'record',
      name: 'time_values',
      fields: [
        {
          name: 'time',
          'field-id': 1,
          type: ['null', clock],
          default: 43_210_000_011,
        },
        {
          name: 'values',
          'field-id': 2,
          type: { type: 'array', 'element-id': 3, items: ['null', timestamp] },
          default: [null, 1_234_567_890_123],
        },
      ],
    };
    const target = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'clock', type: 'time', required: false },
        {
          id: 2,
          name: 'times',
          type: {
            type: 'list',
            'element-id': 3,
            'element-required': false,
            element: 'timestamp_ns',
          },
          required: true,
        },
      ],
    };
    const rows = [
      { time: 7_654_321_987n, values: [-1_234_567_890_123n, null, 12_345n] },
      { time: null, values: [null, 1n] },
    ];
    const physical = compile({
      ...writer,
      fields: writer.fields.map(({ default: _default, ...field }) => field),
    });
    const data = Buffer.concat(rows.map((row) => physical.toBuffer(row)));
    const metadata = compile({ type: 'map', values: 'bytes' });
    const attributes = metadata.toBuffer({
      'avro.schema': Buffer.from(JSON.stringify(writer)),
    });
    const sync = Buffer.alloc(16);
    const long = compile('long');
    const bytes = Buffer.concat([
      Buffer.of(0x4f, 0x62, 0x6a, 1),
      attributes,
      sync,
      long.toBuffer(BigInt(rows.length)),
      long.toBuffer(BigInt(data.length)),
      data,
      sync,
    ]);
    const expected = rows.map(({ time, values }) => ({
      clock: time,
      times: values,
    }));
    const container = decodeAvro(bytes);
    assert.deepEqual(container.schema, writer);
    assert.deepEqual([...decodeRows(container, target)], expected);
    const source = {
      size: bytes.length,
      async read(start, length) {
        return bytes.subarray(start, start + length);
      },
    };
    assert.deepEqual(
      await Array.fromAsync(decodeAvroFile(source, target)),
      expected,
    );
  },
);

test(
  'writes Avro defaults for mixed nullable collections and their containing struct',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-avro-collection-defaults-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        {
          id: 2,
          name: 'details',
          required: false,
          'write-default': {},
          type: {
            type: 'struct',
            fields: [
              {
                id: 3,
                name: 'times',
                required: false,
                type: {
                  type: 'list',
                  'element-id': 4,
                  'element-required': false,
                  element: 'timestamp_ns',
                },
                'write-default': [null, '1969-12-31T23:59:59.999987655'],
              },
              {
                id: 5,
                name: 'samples',
                required: false,
                type: {
                  type: 'map',
                  'key-id': 6,
                  key: 'int',
                  'value-id': 7,
                  'value-required': false,
                  value: 'time',
                },
                'write-default': {
                  keys: [10, 20],
                  values: ['00:00:00.001001', null],
                },
              },
            ],
          },
        },
      ],
    };
    const expected = [
      {
        id: 1n,
        details: {
          times: [null, -12345n],
          samples: new Map([
            [10, 1001n],
            [20, null],
          ]),
        },
      },
    ];
    const table = await (
      await LocalTable.create(root, definition, { formatVersion: 3 })
    ).append([{ id: 1n }], { format: 'avro' });
    const [{ file }] = await table.planFiles();
    for (const bytes of [
      await readFile(new URL(file.path)),
      encodeRows(definition, [{ id: 1n }]),
    ]) {
      const container = decodeAvro(bytes);
      const details = container.schema.fields[1];
      const [times, samples] = avroNode(details.type).fields;
      assert.deepEqual(times.default, [null, -12345]);
      assert.deepEqual(samples.default, [
        { key: 10, value: 1001 },
        { key: 20, value: null },
      ]);
      assert.deepEqual(details.default, {
        times: times.default,
        samples: samples.default,
      });
      assert.deepEqual([...decodeRows(container, definition)], expected);
    }
    assert.deepEqual(await Array.fromAsync(table.scan()), expected);
  },
);

test(
  'reads legacy Avro millisecond timestamps in the requested precision',
  async () => {
    for (const [logicalType, type] of [
      ['timestamp-millis', 'timestamptz'],
      ['local-timestamp-millis', 'timestamp'],
    ]) {
      const stored = { type: 'long', logicalType };
      const bytes = encodeAvro(
        {
          type: 'record',
          name: 'legacy_timestamp',
          fields: [{ name: 't', 'field-id': 1, type: stored }],
        },
        [{ t: -1234n }, { t: 5678n }],
        {},
        'null',
      );
      assert.equal(avroPrimitiveType(stored), type);
      for (const [target, factor] of [
        [type, 1000n],
        [type + '_ns', 1000000n],
      ]) {
        const schema = {
          type: 'struct',
          'schema-id': 0,
          fields: [{ id: 1, name: 't', type: target, required: true }],
        };
        const source = {
          size: bytes.length,
          async read(offset, length) {
            return bytes.subarray(offset, offset + length);
          },
        };
        const expected = [{ t: -1234n * factor }, { t: 5678n * factor }];
        assert.deepEqual([...decodeRows(decodeAvro(bytes), schema)], expected);
        assert.deepEqual(
          await Array.fromAsync(decodeAvroFile(source, schema)),
          expected,
        );
      }
    }
  },
);
