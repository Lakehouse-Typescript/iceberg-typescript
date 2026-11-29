import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  parquetFixture,
  parquetMetadata,
  parquetV1Page,
} from './parquet-fixtures.mjs';
import {
  decodeParquet,
  encodeParquet,
} from 'iceberg-typescript/parquet';
import { LocalTable } from 'iceberg-typescript/table';
import { parquetNativeColumns } from '../../dist/metadata/name-mapping.js';
import { decodeParquetFile } from '../../dist/parquet/index.js';

test('checks legacy Parquet INT96 timestamps in the requested unit', async (
  ) => {
  const day = 86_400_000_000_000n;
  const time = Buffer.alloc(24);
  time.writeBigUInt64LE(day - 1n, 0);
  time.writeInt32LE(2_440_587, 8);
  time.writeBigUInt64LE(0n, 12);
  time.writeInt32LE(2_553_855, 20);
  const bytes = parquetFixture(
    [{ field_1: 3, field_3: 0, field_4: 't', field_9: 1 }],
    [{ path: ['t'], type: 3, pages: [parquetV1Page(time, 2)] }],
    2,
  );
  const definition = (type) => ({
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 't', type, required: true }],
  });
  const source = {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
  const expected = [{ t: -1n }, { t: 113_267n * (day / 1000n) }];
  assert.deepEqual(
    await decodeParquet(bytes, definition('timestamp')),
    expected,
  );
  assert.deepEqual(
    await Array.fromAsync(decodeParquetFile(source, definition('timestamp'))),
    expected,
  );
  await assert.rejects(
    decodeParquet(bytes, definition('timestamp_ns')),
    /Invalid signed 64-bit/,
  );
});

test(
  'reads two-level Parquet lists with primitive or single-field struct elements',
  async () => {
    const levelsAndValue = Buffer.of(
      2,
      0,
      0,
      0,
      2,
      0,
      2,
      0,
      0,
      0,
      2,
      1,
      42,
      0,
      0,
      0,
    );
    for (const wrapper of [undefined, 'array', 'items_tuple']) {
      const root = {
        field_3: 0,
        field_4: 'items',
        field_5: 1,
        field_6: 3,
        field_9: 1,
      };
      const physical = wrapper
        ? [
            root,
            { field_3: 2, field_4: wrapper, field_5: 1, field_9: 2 },
            { field_1: 1, field_3: 0, field_4: 'v', field_9: 3 },
          ]
        : [root, { field_1: 1, field_3: 2, field_4: 'v', field_9: 2 }];
      const path = wrapper ? ['items', wrapper, 'v'] : ['items', 'v'];
      const element = wrapper
        ? {
            type: 'struct',
            fields: [{ id: 3, name: 'v', type: 'int', required: true }],
          }
        : 'int';
      const bytes = parquetFixture(
        physical,
        [{ path, type: 1, pages: [parquetV1Page(levelsAndValue, 1)] }],
        1,
      );
      const definition = {
        type: 'struct',
        'schema-id': 0,
        fields: [
          {
            id: 1,
            name: 'items',
            required: true,
            type: {
              type: 'list',
              'element-id': 2,
              'element-required': true,
              element,
            },
          },
        ],
      };
      const source = {
        size: bytes.length,
        async read(offset, length) {
          return bytes.subarray(offset, offset + length);
        },
      };
      const expected = [{ items: wrapper ? [{ v: 42 }] : [42] }];
      assert.deepEqual(await decodeParquet(bytes, definition), expected);
      assert.deepEqual(
        await Array.fromAsync(
          decodeParquetFile(source, definition, {
            [parquetNativeColumns]: 'nested',
          }),
        ),
        expected,
      );
    }
  },
);

test(
  'reads unannotated fixed UUIDs and both Parquet millisecond time annotations',
  async () => {
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'uuid', required: true },
        { id: 2, name: 'time', type: 'time', required: true },
      ],
    };
    const uuid = 'f79c3e09-677c-4bbd-a479-3f349cb785e7';
    const milliseconds = Buffer.alloc(4);
    milliseconds.writeInt32LE(81_068_123);
    for (const annotation of [
      { field_6: 7 },
      { field_10: { field_7: { field_1: false, field_2: { field_1: {} } } } },
    ]) {
      const bytes = parquetFixture(
        [
          { field_1: 7, field_2: 16, field_3: 0, field_4: 'id', field_9: 1 },
          {
            field_1: 1,
            field_3: 0,
            field_4: 'time',
            field_9: 2,
            ...annotation,
          },
        ],
        [
          {
            path: ['id'],
            type: 7,
            pages: [
              parquetV1Page(Buffer.from(uuid.replaceAll('-', ''), 'hex'), 1),
            ],
          },
          { path: ['time'], type: 1, pages: [parquetV1Page(milliseconds, 1)] },
        ],
        1,
      );
      assert.deepEqual(await decodeParquet(bytes, definition), [
        { id: uuid, time: 81_068_123_000n },
      ]);
    }
  },
);

test(
  'writes Parquet converted types alongside microsecond temporal annotations',
  async () => {
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'clock', type: 'time', required: true },
        { id: 2, name: 'wall', type: 'timestamp', required: true },
        { id: 3, name: 'instant', type: 'timestamptz', required: true },
        { id: 4, name: 'wall_nanos', type: 'timestamp_ns', required: true },
        {
          id: 5,
          name: 'instant_nanos',
          type: 'timestamptz_ns',
          required: true,
        },
      ],
    };
    const rows = [
      {
        clock: 12_345_678_901n,
        wall: -2_000_001n,
        instant: 3_222_111n,
        wall_nanos: -1n,
        instant_nanos: 999_999_999n,
      },
    ];
    const bytes = encodeParquet(definition, rows);
    const physical = parquetMetadata(bytes).schema.slice(1);
    assert.deepEqual(
      physical.map((field) => field.converted_type),
      [
        'TIME_MICROS',
        'TIMESTAMP_MICROS',
        'TIMESTAMP_MICROS',
        undefined,
        undefined,
      ],
    );
    assert.deepEqual(
      physical.map((field) => field.logical_type),
      [
        { type: 'TIME', unit: 'MICROS', isAdjustedToUTC: false },
        { type: 'TIMESTAMP', unit: 'MICROS', isAdjustedToUTC: false },
        { type: 'TIMESTAMP', unit: 'MICROS', isAdjustedToUTC: true },
        { type: 'TIMESTAMP', unit: 'NANOS', isAdjustedToUTC: false },
        { type: 'TIMESTAMP', unit: 'NANOS', isAdjustedToUTC: true },
      ],
    );
    assert.deepEqual(await decodeParquet(bytes, definition), rows);
  },
);

test(
  'projects unknown Parquet collection members as null without changing collection shape',
  async () => {
    const definition = (type) => ({
      type: 'struct',
      'schema-id': 0,
      fields: [
        {
          id: 1,
          name: 'items',
          required: false,
          type: {
            type: 'list',
            'element-id': 2,
            'element-required': false,
            element: type,
          },
        },
        {
          id: 3,
          name: 'entries',
          required: false,
          type: {
            type: 'map',
            'key-id': 4,
            'value-id': 5,
            'value-required': false,
            key: 'string',
            value: type,
          },
        },
      ],
    });
    const absent = { items: null, entries: null };
    const empty = { items: [], entries: new Map() };
    const bytes = encodeParquet(definition('int'), [
      {
        items: [7, null, 8],
        entries: new Map([
          ['a', 9],
          ['b', null],
        ]),
      },
      absent,
      empty,
    ]);
    const expected = [
      {
        items: [null, null, null],
        entries: new Map([
          ['a', null],
          ['b', null],
        ]),
      },
      absent,
      empty,
    ];
    for (const options of [{}, { [parquetNativeColumns]: 'nested' }]) {
      assert.deepEqual(
        await decodeParquet(bytes, definition('unknown'), options),
        expected,
      );
    }
  },
);

test(
  'reads and writes key-only Parquet maps and promotes their values',
  async (t) => {
    const definition = (value, required = false, valueId = 3) => ({
      type: 'struct',
      'schema-id': 0,
      fields: [
        {
          id: 1,
          name: 'attributes',
          required: false,
          type: {
            type: 'map',
            'key-id': 2,
            key: 'string',
            'value-id': valueId,
            value,
            'value-required': required,
          },
        },
      ],
    });
    // Repetition levels [0, 0, 0, 1] and definition levels [0, 1, 2, 2].
    const payload = Buffer.of(
      2,
      0,
      0,
      0,
      3,
      8,
      3,
      0,
      0,
      0,
      3,
      0xa4,
      0,
      1,
      0,
      0,
      0,
      0x61,
      1,
      0,
      0,
      0,
      0x62,
    );
    const bytes = parquetFixture(
      [
        {
          field_3: 1,
          field_4: 'attributes',
          field_5: 1,
          field_6: 1,
          field_9: 1,
        },
        { field_3: 2, field_4: 'key_value', field_5: 1 },
        { field_1: 6, field_3: 0, field_4: 'key', field_6: 0, field_9: 2 },
      ],
      [
        {
          path: ['attributes', 'key_value', 'key'],
          type: 6,
          pages: [parquetV1Page(payload, 4)],
        },
      ],
      3,
    );
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    const expected = [
      { attributes: null },
      { attributes: new Map() },
      {
        attributes: new Map([
          ['a', null],
          ['b', null],
        ]),
      },
    ];
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-parquet-key-only-map-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const path = join(dir, 'input.parquet');
    await writeFile(path, bytes);
    for (const [value, formatVersion] of [
      ['long', 2],
      ['unknown', 3],
    ]) {
      const requested = definition(value);
      assert.deepEqual(await decodeParquet(bytes, requested), expected);
      assert.deepEqual(
        await Array.fromAsync(decodeParquetFile(source, requested)),
        expected,
      );
      const created = await LocalTable.create(join(dir, value), requested, {
        formatVersion,
      });
      const table = await created.appendFiles([
        {
          path,
          format: 'PARQUET',
          partition: {},
          recordCount: 3n,
          fileSize: BigInt(bytes.length),
        },
      ]);
      const arrow = await Array.fromAsync(scanArrow(table, { batchSize: 2 }));
      const maps = arrow.flatMap((batch) =>
        Array.from(batch.getChild('attributes'), (map) =>
          map == null ? null : new Map(map),
        ),
      );
      assert.deepEqual(
        maps,
        expected.map((row) => row.attributes),
      );
    }
    const unknown = definition('unknown');
    assert.deepEqual(
      await decodeParquet(encodeParquet(unknown, expected), unknown),
      expected,
    );

    const created = await LocalTable.create(join(dir, 'written'), unknown, {
      formatVersion: 3,
    });
    const written = await created.append(expected, { format: 'parquet' });
    const promoted = await written.updateSchema(definition('long'));
    assert.deepEqual(await Array.fromAsync(promoted.scan()), expected);

    await assert.rejects(
      decodeParquet(bytes, definition('long', true)),
      /Invalid Parquet map field IDs/,
    );
    const wrongId = encodeParquet(definition('long', false, 4), [
      { attributes: new Map([['a', 1n]]) },
    ]);
    await assert.rejects(
      decodeParquet(wrongId, definition('long')),
      /Invalid Parquet map field IDs/,
    );
  },
);

function mapFixture({
  annotation = 1, ids = true, keyName = 'key', valueName = 'value',
  binaryKey = false,
} = {}) {
  const levels = Buffer.of(4, 0, 0, 0, 2, 0, 2, 1, 2, 0, 0, 0, 4, 1);
  const keys = binaryKey
    ? Buffer.of(1, 0, 0, 0, 99, 1, 0, 0, 0, 99)
    : Buffer.of(7, 0, 0, 0, 7, 0, 0, 0);
  const values = Buffer.of(10, 0, 0, 0, 20, 0, 0, 0);
  const keyType = binaryKey ? 6 : 1;
  const bytes = parquetFixture([
    {
      field_3: 0, field_4: 'lookup', field_5: 1, field_6: annotation,
      ...(ids && { field_9: 1 }),
    },
    { field_3: 2, field_4: 'entries', field_5: 2 },
    {
      field_1: keyType, field_3: 0, field_4: keyName,
      ...(ids && { field_9: 2 }),
    },
    {
      field_1: 1, field_3: 0, field_4: valueName,
      ...(ids && { field_9: 3 }),
    },
  ], [
    {
      path: ['lookup', 'entries', keyName], type: keyType,
      pages: [parquetV1Page(Buffer.concat([levels, keys]), 2)],
    },
    {
      path: ['lookup', 'entries', valueName], type: 1,
      pages: [parquetV1Page(Buffer.concat([levels, values]), 2)],
    },
  ], 1);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{
      name: 'lookup', id: 1, required: true,
      type: {
        type: 'map', 'key-id': 2, key: binaryKey ? 'binary' : 'int',
        'value-id': 3, value: 'int', 'value-required': true,
      },
    }],
  };
  return { bytes, schema };
}

async function checkMapFixture({ bytes, schema }, expected, options) {
  const source = {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
  for (const rows of [
    await decodeParquet(bytes, schema, options),
    await Array.fromAsync(decodeParquetFile(source, schema, options)),
  ]) {
    assert.equal(rows.length, 1);
    assert.deepEqual([...rows[0].lookup], [expected]);
  }
}

test('Parquet maps keep the last value for equal binary keys', async () => {
  await checkMapFixture(mapFixture({ binaryKey: true }), [
    Uint8Array.of(99), 20,
  ]);
});

test('maps renamed Parquet map children to canonical Iceberg names', async () => {
  const nameMapping = [{
    names: ['lookup'], 'field-id': 1,
    fields: [
      { names: ['key'], 'field-id': 2 },
      { names: ['value'], 'field-id': 3 },
    ],
  }];
  for (const annotation of [1, 2]) {
    const fixture = mapFixture({
      annotation, ids: false, keyName: 'k', valueName: 'v',
    });
    await checkMapFixture(fixture, [7, 20], { nameMapping });
  }
});

test('reads a legacy MAP_KEY_VALUE annotation on the outer group', async () => {
  await checkMapFixture(mapFixture({ annotation: 2 }), [7, 20]);
});
