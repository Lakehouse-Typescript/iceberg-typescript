import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createMetadata } from '../../dist/index.js';
import { scanArrow } from '../../dist/entrypoints/arrow.js';
import { LocalTable } from '../../dist/entrypoints/table.js';

const id = { id: 1, name: 'id', type: 'int', required: true };
const schema = (...fields) => ({
  'schema-id': 0,
  type: 'struct',
  fields: [id, ...fields],
});
const list = {
  type: 'list',
  'element-id': 3,
  element: 'int',
  'element-required': true,
};
const map = {
  type: 'map',
  'key-id': 3,
  key: 'int',
  'value-id': 4,
  value: 'int',
  'value-required': true,
};

test(
  'rejects invalid collection defaults before creating or updating a schema',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-invalid-collection-default-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    let table = await LocalTable.create(root, schema(), { formatVersion: 3 });
    table = await table.append([{ id: 1 }]);
    const cases = [
      [list, [null], /Required list element/],
      [list, new Array(1), /Required list element/],
      [map, { keys: [null], values: [1] }, /Required map key/],
      [map, { keys: ['text'], values: [1] }, /Expected safe integer for int/],
      [map, { keys: [1], values: [null] }, /Required map value/],
      [map, { keys: [1, 1], values: [2, 3] }, /Duplicate map default key/],
      [
        { ...map, key: 'binary' },
        { keys: ['0a', '0A'], values: [2, 3] },
        /Duplicate map default key/,
      ],
    ];
    for (const key of ['initial-default', 'write-default']) {
      for (const [type, value, error] of cases) {
        const invalid = schema({
          id: 2,
          name: 'items',
          type,
          required: false,
          [key]: value,
        });
        assert.throws(
          () =>
            createMetadata(table.metadata.location, invalid, {
              formatVersion: 3,
            }),
          error,
        );
        await assert.rejects(table.updateSchema(invalid), error);
      }
    }
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
    assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 1 }]);
  },
);

test('preserves signed zero in map defaults, writes, and rewrites', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-signed-zero-map-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const value = { keys: [-0, 0], values: [7, 9] };
  const evolved = schema({
    id: 2,
    name: 'items',
    type: { ...map, key: 'double' },
    required: false,
    'initial-default': value,
    'write-default': value,
  });
  const pairs = [[-0, 7], [0, 9]];
  const expected = [
    { id: 1, items: pairs },
    { id: 2, items: pairs },
    { id: 3, items: [[-0, 7]] },
    { id: 4, items: new Map([[0, 9]]) },
  ];
  for (const format of ['avro', 'parquet', 'orc']) {
    await t.test(format, async () => {
      let table = await LocalTable.create(join(root, format), schema(), {
        formatVersion: 3,
      });
      table = await table.append([{ id: 1 }], { format });
      table = await table.updateSchema(evolved);
      await assert.rejects(
        table.append([{ id: 2, items: [[-0, 7], [-0, 9]] }], { format }),
        /Duplicate map key/,
      );
      table = await table.append([
        { id: 2 }, { id: 3, items: [[-0, 7]] },
        { id: 4, items: new Map([[0, 9]]) },
      ], { format });
      const rows = async () => (await Array.fromAsync(table.scan()))
        .sort((left, right) => left.id - right.id);
      assert.deepEqual(await rows(), expected);

      table = await table.compact({ selection: { rewriteAll: true }, format });
      assert.deepEqual(await rows(), expected);
      const batches = await Array.fromAsync(scanArrow(table));
      const arrowRows = batches.flatMap((batch) =>
        Array.from(batch, ({ id, items }) => [id, Array.from(items)]));
      arrowRows.sort(([left], [right]) => left - right);
      assert.deepEqual(arrowRows, expected.map(({ id, items }) => [
        id, Array.from(items),
      ]));
    });
  }
});

test('validates map key uniqueness after struct defaults are applied',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-map-key-defaults-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const key = {
      type: 'struct',
      fields: [{
        id: 5, name: 'code', type: 'string', required: false,
        'initial-default': 'A', 'write-default': 'A',
      }],
    };
    const definition = schema({
      id: 2, name: 'items', type: { ...map, key }, required: false,
    });
    for (const format of ['avro', 'parquet', 'orc']) {
      await t.test(format, async () => {
        const table = await LocalTable.create(join(root, format), definition, {
          formatVersion: 3,
        });
        await assert.rejects(table.append([{
          id: 1, items: new Map([[{}, 1], [{ code: 'A' }, 2]]),
        }], { format }), /Duplicate map key/);
        assert.equal((await table.refresh()).metadataLocation,
          table.metadataLocation);
        const written = await table.append([{
          id: 1, items: new Map([[{}, 1], [{ code: null }, 2]]),
        }], { format });
        assert.deepEqual(await Array.fromAsync(written.scan()), [{
          id: 1, items: new Map([[{ code: 'A' }, 1], [{ code: null }, 2]]),
        }]);
      });
    }
  },
);

test(
  'applies defaults with optional collection children and null optional collections',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-optional-collection-default-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const defaults = (value) => ({
      'initial-default': value,
      'write-default': value,
    });
    const evolved = schema(
      {
        id: 2,
        name: 'items',
        type: { ...list, 'element-required': false },
        required: false,
        ...defaults([null, 7]),
      },
      {
        id: 4,
        name: 'counts',
        type: { ...map, 'key-id': 5, 'value-id': 6, 'value-required': false },
        required: false,
        ...defaults({ keys: [1, 2], values: [null, 7] }),
      },
      {
        id: 7,
        name: 'nullable_list',
        type: { ...list, 'element-id': 8 },
        required: false,
        ...defaults(null),
      },
      {
        id: 9,
        name: 'nullable_map',
        type: { ...map, 'key-id': 10, 'value-id': 11 },
        required: false,
        ...defaults(null),
      },
    );
    for (const format of ['avro', 'parquet']) {
      await t.test(format, async () => {
        let table = await LocalTable.create(join(root, format), schema(), {
          formatVersion: 3,
          properties: { 'write.format.default': format },
        });
        table = await table.append([{ id: 1 }]);
        table = await table.updateSchema(evolved);
        table = await table.append([{ id: 2 }]);
        const rows = (await Array.fromAsync(table.scan())).sort(
          (a, b) => a.id - b.id,
        );
        assert.deepEqual(
          rows,
          [1, 2].map((id) => ({
            id,
            items: [null, 7],
            counts: new Map([
              [1, null],
              [2, 7],
            ]),
            nullable_list: null,
            nullable_map: null,
          })),
        );
      });
    }
  },
);
