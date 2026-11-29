import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { decodeSingleValue } from '../../dist/metrics/index.js';
import { decodeV4Manifest, encodeV4Manifest }
  from '../../dist/manifests/v4/codec.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    {
      id: 2,
      name: 'region',
      type: 'string',
      required: false,
      'write-default': 'us',
    },
  ],
};
const region = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'region', transform: 'identity' },
  ],
};
const ref = (id) => ({ type: 'reference', id });
const expr = (type, expression) => ({
  type: 'expr-value',
  'data-type': type,
  expr: expression,
});
const apply = (name, args) => ({
  type: 'apply',
  function: name,
  arguments: args,
});
const bound = (file, type, id, side = 'lowerBounds') =>
  decodeSingleValue(type, file[side].get(id));
const truncation = (input) =>
  apply({ catalog: 'iceberg_functions', identifier: ['truncate'] }, [
    { type: 'literal', value: 10 },
    input,
  ]);

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-stats-fields-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

for (const formatVersion of [3, 4]) {
  test(`v${formatVersion} generates derived statistics for each written file`,
    async (t) => {
    const definitions = [
      { type: 'partition-value', 'partition-field-id': 1000 },
      expr('long', ref(1)),
      expr('string', ref(2)),
      expr('double', apply('rating', [ref(1)])),
      expr('int', { type: 'literal', value: 17 }),
      expr('int', apply('missing_function', [])),
      expr('string', ref(1)),
    ];
    const location = await workspace(t);
    let table = await LocalTable.create(location, schema, {
      formatVersion,
      partitionSpec: region,
      ...(formatVersion === 3 && { statsFields: definitions }),
    });
    if (formatVersion === 4) {
      table = await table.addStatsFields(definitions);
    }
    assert.equal(table.metadata['last-column-id'], 9);
    table = await table.append(
      [{ id: 5 }, { id: 7, region: 'us' }, { id: 10, region: null }],
      {
        format: formatVersion === 4 ? 'parquet' : 'avro',
        maxRowsPerFile: 2,
        statsFunctions: (name, types) =>
          name === 'rating' && types[0] === 'int'
            ? {
                type: 'double',
                deterministic: true,
                evaluate: (id) => (id === 10 ? NaN : id / 2),
              }
            : undefined,
      },
    );

    const reopened = await LocalTable.open(location);
    const tasks = await reopened.planFiles();
    assert.equal(tasks.length, 2);
    const us = tasks.find((task) => task.file.partition.region === 'us').file;
    const other = tasks.find(
      (task) => task.file.partition.region === null,
    ).file;
    assert.equal(us.valueCounts.get(3), 2n);
    assert.equal(bound(us, 'string', 3), 'us');
    assert.equal(bound(us, 'long', 4), 5n);
    assert.equal(bound(us, 'long', 4, 'upperBounds'), 7n);
    assert.equal(bound(us, 'string', 5), 'us');
    assert.equal(bound(us, 'double', 6), 2.5);
    assert.equal(bound(us, 'int', 7), 17);
    assert.equal(us.valueCounts.has(8), false);
    assert.equal(us.valueCounts.has(9), false);
    assert.equal(other.nullCounts.get(3), 1n);
    assert.equal(other.nullCounts.get(5), 1n);
    assert.equal(other.nanCounts.get(6), 1n);
    assert.equal(other.lowerBounds.has(6), false);
    assert.equal(await reopened.countRows(), 3n);
  });
}

test(
  'v4 carries forward derived statistics on a retained leaf and through manifest rewrite',
  async (t) => {
    const location = await workspace(t);
    const statsFields = [expr('long', ref(1))];
    let table = await LocalTable.create(location, schema, {
      formatVersion: 4,
      statsFields,
    });
    table = await table.append([{ id: 8 }]);
    const [original] = await table.planFiles();
    const rootPath = new URL(table.metadata.snapshots.at(-1)['root-manifest']);
    const {
      files: [leaf],
    } = await decodeV4Manifest(await readFile(rootPath));
    const contentStatsFields = [
      { id: 3, name: 'prior_name', type: 'int', required: false },
    ];
    const contentStats = new Map([
      [3, { valueCount: 1n, lowerBound: 8, upperBound: 8 }],
    ]);
    await writeFile(
      rootPath,
      encodeV4Manifest([{ ...leaf, contentStats, tightStats: true }], {
        schemaId: 0,
        contentStatsFields,
      }),
    );

    table = await (await LocalTable.open(location)).append([{ id: 12 }]);
    const { files } = await decodeV4Manifest(
      await readFile(new URL(table.metadata.snapshots.at(-1)['root-manifest'])),
    );
    const retained = files.find((file) => file.location === leaf.location);
    assert.equal(retained.contentStats.get(3).lowerBound, 8n);
    assert.equal(retained.contentStats.get(3).valueCount, 1n);
    assert.equal(retained.tightStats, true);

    table = await table.rewriteManifests();
    const task = (await table.planFiles()).find(
      (task) => task.file.path === original.file.path,
    );
    assert.equal(task.file.valueCounts.get(3), 1n);
    assert.equal(bound(task.file, 'long', 3), 8n);
  },
);

for (const formatVersion of [3, 4]) {
  test(
    'plans v' +
      formatVersion +
      ' scan files with built-in expression statistics',
    async (t) => {
      const location = await workspace(t);
      let table = await LocalTable.create(location, schema, {
        formatVersion,
        properties: { 'write.metadata.metrics.default': 'none' },
      });
      table = await table.append([{ id: 2 }]);
      const [withoutStats] = await table.planFiles();
      table = await table.addStatsFields([expr('int', truncation(ref(1)))]);
      table = await table.append([{ id: 5 }, { id: 14 }], {
        maxRowsPerFile: 1,
      });
      table = await table.updateSchema((edit) =>
        edit.renameColumn('id', 'renamed'),
      );
      const modern = {
        op: 'eq',
        left: truncation({ type: 'reference', name: 'renamed' }),
        right: { type: 'literal', value: 10 },
      };
      const legacy = {
        op: 'eq',
        column: 'renamed',
        transform: 'truncate[10]',
        value: 10,
      };
      for (const where of [modern, legacy]) {
        const tasks = await table.planFiles({ where });
        assert.equal(tasks.length, 2);
        assert.ok(
          tasks.some((task) => task.file.path === withoutStats.file.path),
        );
        assert.deepEqual(
          await Array.fromAsync(table.scan({ where, columns: ['renamed'] })),
          [{ renamed: 14 }],
        );
      }
    },
  );
}

test('does not use custom function metrics as built-in statistics', async (
  t) => {
  const location = await workspace(t);
  const statsFields = [
    expr('int', apply('truncate', [{ type: 'literal', value: 10 }, ref(1)])),
  ];
  let table = await LocalTable.create(location, schema, {
    formatVersion: 4,
    statsFields,
  });
  table = await table.append([{ id: 14 }], {
    statsFunctions: (name) =>
      name === 'truncate'
        ? { type: 'int', deterministic: true, evaluate: () => 0 }
        : undefined,
  });
  const [task] = await table.planFiles();
  assert.equal(bound(task.file, 'int', 3), 0);
  const where = {
    op: 'eq',
    column: 'id',
    transform: 'truncate[10]',
    value: 10,
  };
  assert.deepEqual(
    await Array.fromAsync(table.scan({ columns: ['id'], where })),
    [{ id: 14 }],
  );
});
