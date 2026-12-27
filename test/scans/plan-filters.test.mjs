import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from 'iceberg-typescript/table';
import { iterateTaskGroups, planFiles, planTasks }
  from 'iceberg-typescript/scan';
import { localFileIO } from 'iceberg-typescript/storage';

const id = { id: 1, name: 'id', type: 'int', required: true };

async function createTable(t, fields, rows, partitionSpec) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-plan-filter-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const table = await LocalTable.create(
    directory,
    { type: 'struct', 'schema-id': 0, fields },
    { formatVersion: 2, partitionSpec },
  );
  return table.append(rows, { format: 'avro' });
}

for (const type of ['float', 'double']) {
  test(`cached ${type} scans preserve both signs of zero`, async (t) => {
    const score = { id: 2, name: 'score', type, required: true };
    const partitionSpec = {
      'spec-id': 0,
      fields: [{
        'field-id': 1000, 'source-id': 2, name: 'score', transform: 'identity',
      }],
    };
    const rows = [{ id: 1, score: -0 }];
    const table = await createTable(t, [id, score], rows, partitionSpec);
    for (const compound of [false, true]) {
      for (const value of [0, -0]) {
        const eq = { op: 'eq', column: 'score', value };
        const gt = { op: 'gt', column: 'id', value: 0 };
        const where = compound ? { op: 'and', predicates: [eq, gt] } : eq;
        const expected = rows.filter((row) => Object.is(row.score, value));
        const actual = await Array.fromAsync(table.scan({ where }));
        assert.deepEqual(actual, expected);
        assert.equal(await table.countRows({ where }), BigInt(expected.length));
      }
    }
  });
}

test('file and group plans capture filters before planning', async (t) => {
  const table = await createTable(t, [id], [{ id: 1 }, { id: 2 }]);
  const metadata = table.metadata;
  const planners = [
    (options) => table.planFiles(options),
    (options) => table.planTasks(options),
    (options) => Array.fromAsync(table.iterateTaskGroups(options)),
    (options) => planFiles(localFileIO, metadata, options),
    (options) => planTasks(localFileIO, metadata, options),
    (options) =>
      Array.fromAsync(iterateTaskGroups(localFileIO, metadata, options)),
  ];
  for (const plan of planners) {
    const where = { op: 'in', column: 'id', values: [1] };
    const pending = plan({ where });
    where.values[0] = 2;
    const tasks = (await pending).flat();
    where.values.length = 0;
    assert.deepEqual(await Array.fromAsync(table.scan({}, tasks)), [{ id: 1 }]);
    await assert.rejects(
      Array.fromAsync(table.scan({ where }, tasks)), /different filter/,
    );
  }
});

test('reused plans resolve residuals with the planned case mode', async (t) => {
  const table = await createTable(t, [id], [{ id: 1 }, { id: 2 }]);
  const where = { op: 'eq', column: 'ID', value: 2 };
  const tasks = await table.planFiles({ where, caseSensitive: false });
  for (const options of [{}, { where }]) {
    assert.deepEqual(await Array.fromAsync(table.scan(options, tasks)), [
      { id: 2 },
    ]);
  }
  await assert.rejects(
    Array.fromAsync(table.scan({ caseSensitive: true }, tasks)),
    /different filter/,
  );
});

test('combined tasks use compatible filters in either order', async (t) => {
  let table = await createTable(t, [id], [{ id: 1 }, { id: 2 }]);
  table = await table.append([{ id: 3 }, { id: 4 }], { format: 'avro' });
  const where = { op: 'eq', column: '_pos', value: 1n };
  const all = await table.planFiles();
  const selected = await table.planFiles({ where });
  const ignored = await table.planFiles({ where, ignoreResiduals: true });
  const data = { op: 'gt', column: 'id', value: 0 };
  const strict = await table.planFiles({ where: data });
  const folded = await table.planFiles({ where: data, caseSensitive: false });
  const other = await table.planFiles({ where: { ...data, value: 1 } });
  const external = { ...all[1] };
  delete external.scanContext;
  for (const pair of [
    [selected[0], all[1]],
    [selected[0], external],
    [selected[0], ignored[1]],
    [strict[0], folded[1]],
    [strict[0], other[1]],
  ]) {
    for (const tasks of [pair, pair.toReversed()]) {
      await assert.rejects(
        Array.fromAsync(table.scan({}, tasks)), /different filter/,
      );
    }
  }

  const cloned = selected.map((task) => structuredClone(task));
  for (const scan of [table.scan({}, cloned), table.scan({ where }, all)]) {
    const ids = await Array.fromAsync(scan, (row) => row.id);
    assert.deepEqual(ids.sort(), [2, 4]);
  }
});

test('a local plan keeps the runtime evaluator and checks its identity',
  async (t) => {
    const table = await createTable(t, [id], [{ id: 1 }, { id: 2 }]);
    const runtime = { op: 'runtime', evaluate: (row) => row.id === 2 };
    const where = { op: 'not', predicate: runtime };
    const tasks = await table.scan().where(where).planFiles();
    assert.deepEqual(await Array.fromAsync(table.scan({ where }, tasks)), [
      { id: 1 },
    ]);
    runtime.evaluate = () => false;
    assert.deepEqual(await Array.fromAsync(table.scan({}, tasks)), [{ id: 1 }]);
    await assert.rejects(
      Array.fromAsync(table.scan({ where }, tasks)), /different filter/,
    );
  });

test('runtime filters can read collections inside conditional expressions',
  async (t) => {
    const items = {
      id: 2, name: 'items', required: true,
      type: {
        type: 'list', 'element-id': 3, element: 'int', 'element-required': true,
      },
    };
    const labels = {
      id: 4, name: 'labels', required: true,
      type: {
        type: 'map', 'key-id': 5, key: 'string', 'value-id': 6,
        value: 'int', 'value-required': true,
      },
    };
    const table = await createTable(t, [id, items, labels], [
      { id: 1, items: [1], labels: new Map([['count', 2]]) },
      { id: 2, items: [], labels: new Map([['count', 0]]) },
    ]);
    const runtime = {
      op: 'runtime',
      evaluate: (row) => row.items.length === row.labels.get('count'),
    };
    const conditional = {
      type: 'apply', function: 'if_else',
      arguments: [
        runtime, { type: 'literal', value: 1 }, { type: 'literal', value: 0 },
      ],
    };
    const eq = {
      op: 'eq', left: conditional, right: { type: 'literal', value: 1 },
    };
    for (const where of [runtime, eq]) {
      const query = { where, columns: ['id'] };
      const tasks = await table.planFiles(query);
      const expected = [{ id: 2 }];
      assert.deepEqual(await Array.fromAsync(table.scan(query)), expected);
      assert.deepEqual(await Array.fromAsync(
        table.scan({ columns: ['id'] }, tasks),
      ), expected);
      assert.equal(await table.countRows({ where }), 1n);
    }
  });

test('batch scans recognize the original binary filter on a reused plan',
  async (t) => {
    const key = { id: 2, name: 'key', type: 'binary', required: true };
    const rows = [1, 2].map((id) => ({ id, key: Buffer.of(id) }));
    const table = await createTable(t, [id, key], rows);
    const where = { op: 'eq', column: 'key', value: Buffer.of(1) };
    const options = { columns: ['id'], where };
    const tasks = await table.planFiles(options);
    const batches = await Array.fromAsync(table.scanRowBatches(options, tasks));
    assert.deepEqual(batches.flat(), [{ id: 1 }]);
    const mixed = {
      ...options,
      where: { op: 'and', predicates: [
        where, { op: 'eq', column: '_pos', value: 0n },
      ] },
    };
    const planned = await table.planFiles(mixed);
    assert.deepEqual(
      (await Array.fromAsync(table.scanRowBatches(mixed, planned))).flat(),
      [{ id: 1 }],
    );
    const columns = await Array.fromAsync(table.scanColumns(mixed, planned));
    assert.deepEqual([...columns[0].columns.id], [1]);
    where.value[0] = 2;
    await assert.rejects(
      Array.fromAsync(table.scanColumns(options, tasks)), /different filter/,
    );
  });

test('planned metadata filters retain row positions and safe file pruning',
  async (t) => {
    let table = await createTable(t, [id], [{ id: 1 }, { id: 2 }]);
    table = await table.append([{ id: 3 }, { id: 4 }], { format: 'avro' });
    const data = { op: 'lt', column: 'id', value: 3 };
    const position = { op: 'eq', column: '_POS', value: 1n };
    for (const op of ['and', 'or']) {
      const where = { op, predicates: [data, position] };
      const options = { where, caseSensitive: false, statsFields: [] };
      const expected = op === 'and' ? [2] : [1, 2, 4];
      for (const tasks of [
        await table.planFiles(options),
        (await table.planTasks(options)).flat(),
        (await Array.fromAsync(table.iterateTaskGroups(options))).flat(),
      ]) {
        assert.equal(tasks.length, op === 'and' ? 1 : 2);
        assert.deepEqual(tasks[0].residual, where);
        const rows = await Array.fromAsync(table.scan({}, tasks));
        assert.deepEqual(rows.map((row) => row.id).sort(), expected);
        const batches = await Array.fromAsync(
          table.scanRowBatches({ where }, structuredClone(tasks)),
        );
        assert.deepEqual(batches.flat().map((row) => row.id).sort(), expected);
      }
    }
    const ignored = await table.planFiles({
      where: { op: 'and', predicates: [data, position] },
      ignoreResiduals: true, caseSensitive: false,
    });
    assert.equal(ignored.length, 1);
    assert.equal(ignored[0].residual, undefined);
    assert.deepEqual(await Array.fromAsync(table.scan({}, ignored)), [
      { id: 1 }, { id: 2 },
    ]);
  });

test('planned deletion filters include deleted rows only on request',
  async (t) => {
    let table = await createTable(t, [id], [{ id: 1 }, { id: 2 }]);
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions([{ path: file.path, position: 1n }]);
    const where = { op: 'eq', column: '_deleted', value: true };
    const tasks = await table.scan().where(where).planFiles();
    assert.deepEqual(await Array.fromAsync(table.scan({}, tasks)), [{ id: 2 }]);
    assert.deepEqual(await Array.fromAsync(table.scan({ where }, tasks)), [
      { id: 2 },
    ]);
    assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 1 }]);
    await assert.rejects(table.planFiles({
      where: { op: 'eq', column: '_row_id', value: 1n },
    }), { icebergCode: 'UNSUPPORTED_FEATURE' });
    await assert.rejects(table.planFiles({
      where: { op: 'or', predicates: [
        where, { op: 'eq', column: 'missing', value: 1 },
      ] },
    }), /Unknown filter column missing/);
    await assert.rejects(table.planFiles({ where: { op: 'bogus' } }),
      { icebergCode: 'INVALID_ARGUMENT' });
  });

test('planning reports malformed filter inputs as invalid arguments',
  async (t) => {
    const table = await createTable(t, [id], [{ id: 1 }]);
    const ref = { type: 'reference', name: 'id' };
    const apply = { type: 'apply', function: 'identity' };
    for (const where of [
      { op: 'eq', left: null, right: ref },
      { op: 'eq', left: ref },
      { op: 'eq', child: ref },
      { op: 'is-null', left: ref, right: ref },
      { op: 'is-null', child: { type: 'extract', source: null } },
      { op: 'is-null', child: { type: 'reference' } },
      { op: 'is-null', child: { type: 'unknown' } },
      { op: 'is-null', child: apply },
      { op: 'is-null', child: { ...apply, arguments: [null] } },
      { op: 'in', child: ref, values: [null] },
      { op: 'eq', column: null, value: 1 },
      { op: 'eq', column: 'id', value: () => 1 },
      { op: 'eq', left: ref, right: { type: 'literal', value: Symbol() } },
    ]) {
      await assert.rejects(table.planFiles({ where }), {
        icebergCode: 'INVALID_ARGUMENT',
      });
    }
  });

test('planned statistics, snapshot dates and projected paths are captured',
  async (t) => {
    const table = await createTable(t, [id], [{ id: 1 }]);
    const asOf = new Date(Number(table.metadata['last-updated-ms']));
    const path = ['id'];
    const pending = table.planFiles({ asOf, statsFields: [path] });
    const scan = table.scan({ asOf, columns: [path] });
    path[0] = 'missing';
    asOf.setTime(0);
    const tasks = await pending;
    assert.deepEqual([...tasks[0].file.valueCounts.keys()], [1]);
    assert.deepEqual(await Array.fromAsync(scan), [{ id: 1 }]);
  });
