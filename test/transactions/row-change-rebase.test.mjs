import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const where = { op: 'eq', column: 'id', value: 1n };
const ids = async (table) =>
  (await Array.fromAsync(table.scan(), ({ id }) => Number(id))).sort();

async function start(t, formatVersion = 2, properties = {}) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-row-rebase-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const definition = formatVersion === 4
    ? schema
    : { ...schema, 'identifier-field-ids': [1] };
  return (await LocalTable.create(dir, definition, {
    formatVersion,
    properties: { 'commit.retry.min-wait-ms': '0', ...properties },
  })).append([{ id: 1n }]);
}

async function restConflictCatalog(tables, concurrent) {
  const local = new Map(Object.entries(tables));
  const metadata = new Map(
    [...local].map(([name, table]) => [name, structuredClone(table.metadata)]),
  );
  const names = new Map(
    [...local.keys()].map((name) => [name, {
      namespace: ['test'], name,
    }]),
  );
  const response = (name) => new Response(stringifyIcebergJson({
    metadata: metadata.get(name),
    'metadata-location': local.get(name).metadataLocation,
  }));
  const conflict = () => new Response(JSON.stringify({
    error: { type: 'CommitFailedException', message: 'conflict' },
  }), { status: 409 });
  const apply = (name, updates) => {
    const state = metadata.get(name);
    for (const update of updates) {
      if (update.action === 'add-snapshot') {
        const { snapshot } = update;
        state.snapshots.push(snapshot);
        state['current-snapshot-id'] = snapshot['snapshot-id'];
        state['last-sequence-number'] = snapshot['sequence-number'];
        if (snapshot['first-row-id'] !== undefined) {
          state['next-row-id'] =
            snapshot['first-row-id'] + snapshot['added-rows'];
        }
      } else if (update.action === 'set-snapshot-ref') {
        state.refs[update['ref-name']] = {
          ...state.refs[update['ref-name']],
          'snapshot-id': update['snapshot-id'],
        };
      }
    }
  };
  let commits = 0;
  let raced = false;
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return new Response('{}');
      }
      if (request.method === 'GET') {
        return response(url.pathname.split('/').at(-1));
      }
      if (!raced) {
        raced = true;
        const [name] = local.keys();
        const updated = await concurrent(local.get(name));
        local.set(name, updated);
        metadata.set(name, structuredClone(updated.metadata));
        commits++;
        return conflict();
      }
      commits++;
      if (url.pathname.endsWith('/transactions/commit')) {
        const { 'table-changes': changes } = parseIcebergJson(request.body);
        for (const change of changes) {
          apply(change.identifier.name, change.updates);
        }
        return new Response(null, { status: 204 });
      }
      const name = url.pathname.split('/').at(-1);
      const { updates } = parseIcebergJson(request.body);
      apply(name, updates);
      return response(name);
    },
  });
  return {
    catalog,
    id: (name) => names.get(name),
    commits: () => commits,
    names: [...names.keys()],
  };
}

const operations = [
  ['overwriteFiles', 2, (table, _path, options) =>
    table.overwriteFiles(where, [], options)],
  ['deleteWhere', 2, (table, _path, options) =>
    table.deleteWhere(where, options)],
  ['deletePositions', 2, (table, path, options) =>
    table.deletePositions([{ path, position: 0n }], options)],
  ['deletePositions', 3, (table, path, options) =>
    table.deletePositions([{ path, position: 0n }], options)],
  ['deletePositions', 4, (table, path, options) =>
    table.deletePositions([{ path, position: 0n }], options)],
  ['deleteEqual', 2, (table, _path, options) =>
    table.deleteEqual(['id'], [{ id: 1n }].values(), options)],
  ['removeFiles', 2, (table, path, options) =>
    table.removeFiles([path].values(), options)],
];

for (const [name, version, run] of operations) {
  test(`${name} v${version} retries a disjoint append`, async (t) => {
    const base = await start(t, version);
    const [{ file: { path } }] = await base.planFiles();
    let attempts = 0;
    const committed = await run(base, path, {
      async onProgress(event) {
        if (event.phase === 'commit' && ++attempts === 1) {
          await base.append([{ id: 2n }]);
        }
      },
    });
    assert.equal(attempts, 2);
    assert.deepEqual(await ids(committed), [2]);
  });
}

test('merge publishes a prepared change once after a disjoint append', async (
  t,
) => {
  const base = await start(t);
  let calls = 0;
  let attempts = 0;
  const table = await base.mergeInto([{ id: 1n }].values(), {
    whenMatched() {
      calls++;
      return { action: 'update', values: { id: 3n } };
    },
    async onProgress(event) {
      if (event.phase === 'commit' && ++attempts === 1) {
        await base.append([{ id: 2n }]);
      }
    },
  });
  assert.equal(calls, 1);
  assert.equal(attempts, 2);
  assert.deepEqual(await ids(table), [2, 3]);
});

test('predicate delete re-evaluates overlapping appends when selected', async (
  t,
) => {
  const base = await start(t);
  let attempts = 0;
  const table = await base.deleteWhere(where, {
    conflict: 'delete-latest',
    async onProgress(event) {
      if (event.phase === 'commit' && ++attempts === 1) {
        await base.append([{ id: 1n }, { id: 2n }]);
      }
    },
  });
  assert.equal(attempts, 2);
  assert.deepEqual(await ids(table), [2]);
});

test('REST overwrite republishes against a disjoint append', async (t) => {
  let base = await start(t);
  let metadata = structuredClone(base.metadata);
  let attempts = 0;
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, request) {
      const acknowledge = () => new Response(stringifyIcebergJson({
        metadata, 'metadata-location': base.metadataLocation,
      }));
      if (url.pathname === '/v1/config') {
        return new Response('{}');
      }
      if (request.method === 'GET') {
        return acknowledge();
      }
      if (++attempts === 1) {
        base = await base.append([{ id: 2n }]);
        metadata = structuredClone(base.metadata);
        return new Response(JSON.stringify({
          error: { type: 'CommitFailedException', message: 'conflict' },
        }), { status: 409 });
      }
      const { requirements, updates } = parseIcebergJson(request.body);
      const ref = requirements.find(({ type }) =>
        type === 'assert-ref-snapshot-id');
      assert.equal(BigInt(ref['snapshot-id']), metadata['current-snapshot-id']);
      const { snapshot } = updates.find(
        ({ action }) => action === 'add-snapshot',
      );
      metadata.snapshots.push(snapshot);
      metadata['current-snapshot-id'] = snapshot['snapshot-id'];
      metadata['last-sequence-number'] = snapshot['sequence-number'];
      metadata.refs.main['snapshot-id'] = snapshot['snapshot-id'];
      return acknowledge();
    },
  });
  const id = { namespace: ['test'], name: 'table' };
  await catalog.overwriteFiles(id, where, []);
  assert.equal(attempts, 2);
  assert.deepEqual(await ids(await catalog.openTable(id)), [2]);
});

test('REST row update rejects a retry after a same-row update', async (t) => {
  const base = await start(t, 2, { 'write.update.mode': 'merge-on-read' });
  const rest = await restConflictCatalog(
    { table: base },
    (table) => table.updateWhere(where, { id: 2n }),
  );
  await assert.rejects(
    rest.catalog.transaction(rest.id('table'), (tx) =>
      tx.updateWhere(where, { id: 3n })
    ),
    { icebergCode: 'COMMIT_CONFLICT' },
  );
  assert.equal(rest.commits(), 1);
  assert.deepEqual(
    await ids(await rest.catalog.openTable(rest.id('table'))),
    [2],
  );
});

for (const version of [2, 3]) {
  test(
    `REST row update rejects a retry after a v${version} equality delete`,
    async (t) => {
      const base = await start(t, version, {
        'write.update.mode': 'merge-on-read',
      });
      const rest = await restConflictCatalog(
        { table: base },
        (table) => table.deleteEqual(['id'], [{ id: 1n }].values()),
      );
      await assert.rejects(
        rest.catalog.transaction(rest.id('table'), (tx) =>
          tx.updateWhere(where, { id: 2n })
        ),
        { icebergCode: 'COMMIT_CONFLICT' },
      );
      assert.equal(rest.commits(), 1);
      assert.deepEqual(
        await ids(await rest.catalog.openTable(rest.id('table'))),
        [],
      );
    },
  );
}

test('multi-table REST row update rejects a retry after a same-row update', async (
  t,
) => {
  const first = await start(t, 2, { 'write.update.mode': 'merge-on-read' });
  const second = await start(t);
  const rest = await restConflictCatalog(
    { first, second },
    (table) => table.updateWhere(where, { id: 2n }),
  );
  const [firstId, secondId] = rest.names.map(rest.id);
  await assert.rejects(
    rest.catalog.transaction([firstId, secondId], (tx) =>
      tx.table(firstId).updateWhere(where, { id: 3n })
    ),
    { icebergCode: 'COMMIT_CONFLICT' },
  );
  assert.equal(rest.commits(), 1);
  assert.deepEqual(await ids(await rest.catalog.openTable(firstId)), [2]);
  assert.deepEqual(await ids(await rest.catalog.openTable(secondId)), [1]);
});

test('REST row update safely retries after a disjoint append', async (t) => {
  const base = await start(t, 2, { 'write.update.mode': 'merge-on-read' });
  const rest = await restConflictCatalog(
    { table: base },
    (table) => table.append([{ id: 2n }]),
  );
  await rest.catalog.transaction(rest.id('table'), (tx) =>
    tx.updateWhere(where, { id: 3n })
  );
  assert.equal(rest.commits(), 2);
  assert.deepEqual(
    await ids(await rest.catalog.openTable(rest.id('table'))),
    [2, 3],
  );
});

test('REST transaction checks the snapshot before consuming input', async t => {
  const base = await start(t);
  const rest = await restConflictCatalog({ table: base }, () => base);
  const id = rest.id('table');
  const options = { expectedSnapshotId: null };
  const input = {
    [Symbol.iterator]() { assert.fail('stale snapshot reached the input'); },
  };
  for (const run of [
    tx => tx.append(input, options),
    tx => tx.appendFiles(input, options),
    tx => tx.appendManifests(input, options),
    tx => tx.replacePartitions(input, options),
    tx => tx.mergeInto(input, options),
    tx => tx.updateWhere(where, { id: 3n }, options),
  ]) {
    await assert.rejects(rest.catalog.transaction(id, run), {
      icebergCode: 'COMMIT_CONFLICT',
    });
  }
  assert.equal(rest.commits(), 0);
});

for (const multi of [false, true]) {
  const kind = multi ? 'multi-table' : 'single-table';
  test('REST ' + kind + ' retry keeps the original snapshot requirement',
    async t => {
      const base = await start(t);
      const tables = multi ? { first: base, second: await start(t) }
        : { first: base };
      const rest = await restConflictCatalog(tables, table =>
        table.append([{ id: 2n }]));
      const [first, second] = rest.names.map(rest.id);
      const options = {
        expectedSnapshotId: base.metadata['current-snapshot-id'],
      };
      await assert.rejects(rest.catalog.transaction(
        multi ? [first, second] : first,
        async tx => {
          const target = multi ? tx.table(first) : tx;
          await target.append([{ id: 3n }], options);
          if (multi) {
            await tx.table(second).append([{ id: 4n }]);
          }
        },
      ), { icebergCode: 'COMMIT_CONFLICT' });
      assert.equal(rest.commits(), 1);
      assert.deepEqual(await ids(await rest.catalog.openTable(first)), [1, 2]);
      if (multi) {
        assert.deepEqual(await ids(await rest.catalog.openTable(second)), [1]);
      }
    });
}

test('file overwrite follows the current head through repeated conflicts',
async (
  t,
) => {
  const base = await start(t);
  const original = base.metadata['current-snapshot-id'];
  let concurrent = base;
  let attempts = 0;
  const result = await base.overwriteFiles(where, [], {
    async onProgress(event) {
      if (event.phase === 'commit') {
        attempts++;
        if (attempts === 1) {
          concurrent = await base.append([{ id: 2n }]);
        } else if (attempts === 2) {
          await concurrent.rollback(original);
        }
      }
    },
  });
  assert.equal(attempts, 3);
  assert.deepEqual(await ids(result), []);
});

test('equality delete keeps a concurrently appended matching row', async (
  t,
) => {
  const base = await start(t);
  let attempts = 0;
  await assert.rejects(base.deleteEqual(['id'], [{ id: 1n }].values(), {
    async onProgress(event) {
      if (event.phase === 'commit' && ++attempts === 1) {
        await base.append([{ id: 1n }]);
      }
    },
  }), { icebergCode: 'COMMIT_CONFLICT' });
  assert.equal(attempts, 1);
  assert.deepEqual(await ids(await base.refresh()), [1, 1]);
});

test('update captures the predicate and patch before yielding', async (t) => {
  const base = await (await start(t)).append([{ id: 2n }]);
  const values = [1n];
  const patch = { id: 3n };
  const pending = base.updateWhere({
    op: 'and',
    predicates: [
      { op: 'in', column: 'id', values },
      { op: 'runtime', evaluate: () => true },
    ],
  }, patch);
  values[0] = 2n;
  patch.id = 4n;
  assert.deepEqual(await ids(await pending), [2, 3]);
});

test('update checks the original filter after a concurrent append', async t => {
  const base = await start(t);
  const filter = { ...where };
  let attempts = 0;
  await assert.rejects(base.updateWhere(filter, () => ({ id: 3n }), {
    async onProgress(event) {
      if (event.phase === 'commit' && ++attempts === 1) {
        filter.value = 2n;
        await base.append([{ id: 1n }]);
      }
    },
  }), { icebergCode: 'COMMIT_CONFLICT' });
  assert.equal(attempts, 1);
  assert.deepEqual(await ids(await base.refresh()), [1, 1]);
});

test('REST update replans with the original filter and patch', async (t) => {
  const base = await start(t);
  const filter = { ...where };
  const patch = { id: 3n };
  const rest = await restConflictCatalog({ table: base }, table => {
    filter.value = 2n;
    patch.id = 4n;
    return table.append([{ id: 1n }, { id: 2n }]);
  });
  const loaded = await rest.catalog.loadTable(rest.id('table'));
  const result = await loaded.updateWhere(filter, patch);
  assert.equal(rest.commits(), 2);
  assert.deepEqual(await ids(result), [2, 3, 3]);
});

for (const action of ['update', 'delete', 'merge']) {
  test('REST transaction keeps the original ' + action + ' filter', async t => {
    const base = await start(t);
    const filter = { ...where };
    const rest = await restConflictCatalog({ table: base }, table => {
      filter.value = 2n;
      return table.append([{ id: 1n }]);
    });
    await assert.rejects(rest.catalog.transaction(rest.id('table'), tx => {
      if (action === 'delete') {
        return tx.deleteWhere(filter);
      }
      if (action === 'merge') {
        return tx.mergeInto([{ id: 1n }], { targetFilter: filter });
      }
      return tx.updateWhere(filter, { id: 3n });
    }), { icebergCode: 'COMMIT_CONFLICT' });
    assert.equal(rest.commits(), 1);
  });
}

test('merge captures keys, null matching and the target filter', async t => {
  const base = await start(t);
  const keys = ['id'];
  const nullKeysMatch = [true];
  const targetFilter = { ...where };
  const pending = base.mergeInto([{ id: 1n }], {
    keys,
    nullKeysMatch,
    targetFilter,
    whenMatched: () => ({ action: 'delete' }),
  });
  keys[0] = 'other';
  nullKeysMatch.length = 0;
  targetFilter.value = 2n;
  assert.deepEqual(await ids(await pending), []);
});

for (const conflict of ['fail', 'replace-latest']) {
  test('REST transaction replaces an overlapping partition with ' + conflict,
    async t => {
      const base = await start(t);
      const rest = await restConflictCatalog({ table: base }, table =>
        table.append([{ id: 2n }]));
      const id = rest.id('table');
      let reads = 0;
      const input = {
        *[Symbol.iterator]() {
          assert.equal(++reads, 1);
          yield { id: 3n };
        },
      };
      const pending = rest.catalog.transaction(id, tx =>
        tx.replacePartitions(input, { conflict }));
      if (conflict === 'fail') {
        await assert.rejects(pending, { icebergCode: 'COMMIT_CONFLICT' });
        assert.equal(rest.commits(), 1);
        assert.deepEqual(await ids(await rest.catalog.openTable(id)), [1, 2]);
      } else {
        await pending;
        assert.equal(rest.commits(), 2);
        assert.deepEqual(await ids(await rest.catalog.openTable(id)), [3]);
      }
      assert.equal(reads, 1);
    });
}

for (const formatVersion of [3, 4]) {
  test(`REST v${formatVersion} retries a disjoint replacement`, async t => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-replace-partition-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const table = await LocalTable.create(dir, schema, {
      formatVersion,
      properties: { 'commit.retry.min-wait-ms': '0' },
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'field-id': 1000, name: 'key', 'source-id': 1, transform: 'identity',
        }],
      },
    });
    const base = await table.append([{ id: 1n }, { id: 1n }]);
    const rest = await restConflictCatalog({ table: base }, current =>
      current.append([{ id: 2n }]));
    const id = rest.id('table');
    await rest.catalog.transaction(id, async tx => {
      // A replay assigns the staged append a new sequence number.
      await tx.append([{ id: 1n }]);
      await tx.replacePartitions([{ id: 1n }].values());
    });
    assert.equal(rest.commits(), 2);
    assert.deepEqual(await ids(await rest.catalog.openTable(id)), [1, 2]);
  });
}

test('row-filter replacements protect matching equality deletes', async t => {
  const base = await start(t);
  const rest = await restConflictCatalog({ table: base }, table =>
    table.deleteEqual(['id'], [{ id: 1n }]));
  const id = rest.id('table');
  await assert.rejects(rest.catalog.replacePartitions(id, [{ id: 1n }], {
    overwriteByRowFilter: where,
  }), { icebergCode: 'COMMIT_CONFLICT' });
  assert.equal(rest.commits(), 1);
  assert.deepEqual(await ids(await rest.catalog.openTable(id)), []);
});

test('v4 filter replacements detect column updates on the same path', async t => {
  const base = await start(t, 4);
  const rest = await restConflictCatalog({ table: base }, table =>
    table.updateWhere(where, { id: 4n }, { columnFiles: true }));
  const id = rest.id('table');
  await assert.rejects(rest.catalog.replacePartitions(id, [{ id: 3n }], {
    overwriteByRowFilter: true,
  }), { icebergCode: 'COMMIT_CONFLICT' });
  assert.equal(rest.commits(), 1);
  assert.deepEqual(await ids(await rest.catalog.openTable(id)), [4]);
});

test('empty REST replacements honor explicit filters across retries', async (t) => {
  const base = await start(t);
  const rest = await restConflictCatalog(
    { table: base }, (table) => table.append([{ id: 2n }]),
  );
  const id = rest.id('table');
  await rest.catalog.replacePartitions(id, []);
  assert.equal(rest.commits(), 0);

  const filter = { ...where };
  const pending = rest.catalog.replacePartitions(id, [], {
    overwriteByRowFilter: filter,
  });
  filter.value = 2n;
  await pending;
  assert.equal(rest.commits(), 2);
  assert.deepEqual(await ids(await rest.catalog.openTable(id)), [2]);

  await rest.catalog.transaction(id, async (tx) => {
    await tx.replacePartitions([]);
    assert.deepEqual(await ids(tx.table), [2]);
    await tx.replacePartitions([], { overwriteByRowFilter: true });
    assert.deepEqual(await ids(tx.table), []);
  });
  assert.deepEqual(await ids(await rest.catalog.openTable(id)), []);
});

test('delete retries keep the predicate from the original call', async (t) => {
  const base = await start(t);
  const filter = { ...where };
  await assert.rejects(base.deleteWhere(filter, {
    async onProgress(event) {
      if (event.phase === 'commit') {
        filter.value = 2n;
        await base.append([{ id: 1n }]);
      }
    },
  }), { icebergCode: 'COMMIT_CONFLICT' });
  assert.deepEqual(await ids(await base.refresh()), [1, 1]);
});

for (const mode of ['copy-on-write', 'merge-on-read']) {
  test('counted deletes report visible matches in ' + mode, async t => {
    const initial = await start(t, 2, { 'write.delete.mode': mode });
    const base = await initial.append([{id: 1n}, {id: 2n}, {id: 3n}]);
    const result = await base.deleteWhereWithCount(where);
    assert.equal(result.rowsAffected, 2n);
    assert.deepEqual(await ids(result.table), [2, 3]);
    const unchanged = await result.table.deleteWhereWithCount(where);
    assert.equal(unchanged.rowsAffected, 0n);
    const remaining = await unchanged.table.deleteWhereWithCount({
      op: 'gte', column: 'id', value: 1n,
    });
    assert.equal(remaining.rowsAffected, 2n);
    assert.deepEqual(await ids(remaining.table), []);
  });
}

test('counted delete-latest reports only the final plan after a conflict', async t => {
  const base = await start(t);
  let attempts = 0;
  const result = await base.deleteWhereWithCount(where, {
    conflict: 'delete-latest',
    async onProgress(event) {
      if (event.phase === 'commit' && ++attempts === 1) {
        await base.append([{id: 1n}, {id: 2n}]);
      }
    },
  });
  assert.equal(attempts, 2);
  assert.equal(result.rowsAffected, 2n);
  assert.deepEqual(await ids(result.table), [2]);
});

for (const mode of ['copy-on-write', 'merge-on-read']) {
  test('REST counted delete uses the replanned matches in ' + mode, async t => {
    const base = await start(t, 2, { 'write.delete.mode': mode });
    const rest = await restConflictCatalog({ table: base },
      table => table.append([{ id: 1n }, { id: 2n }]));
    const loaded = await rest.catalog.loadTable(rest.id('table'));
    const result = await loaded.deleteWhereWithCount(where, {
      conflict: 'delete-latest',
    });
    assert.equal(rest.commits(), 2);
    assert.equal(result.rowsAffected, 2n);
    assert.deepEqual(await ids(result.table), [2]);
    const unchanged = await result.table.deleteWhereWithCount(where);
    assert.equal(unchanged.rowsAffected, 0n);
    assert.equal(rest.commits(), 2);
  });
}

test('REST counted delete discards obsolete matches after a concurrent delete', async t => {
  const base = await start(t);
  const rest = await restConflictCatalog(
    { table: base }, table => table.deleteWhere(where),
  );
  const loaded = await rest.catalog.loadTable(rest.id('table'));
  const result = await loaded.deleteWhereWithCount(where, {
    conflict: 'delete-latest',
  });
  assert.equal(result.rowsAffected, 0n);
  assert.equal(rest.commits(), 1);
  assert.deepEqual(await ids(result.table), []);
});
