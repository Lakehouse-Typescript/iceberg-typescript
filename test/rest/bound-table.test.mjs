import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  bindTable, defineSchema, isRegisterableCatalog, isTransactionalCatalog,
  isUnregisterableCatalog, parseIcebergJson, required, RestCatalog,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { applyTableCommit } from '../../dist/entrypoints/rest.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = defineSchema([required('id', 'long')]);
const id = { namespace: ['ns'], name: 'events' };
const response = (body) => new Response(stringifyIcebergJson(body));

async function fixture(t, prepare) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-rest-bound-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const local = await LocalTable.create(directory, schema, {
    formatVersion: 2,
    properties: { 'commit.retry.min-wait-ms': '0' },
  });
  let current = prepare ? (await prepare(local)).metadata : local.metadata;
  let replacement;
  let commits = 0;
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    allowLocalFileIO: true,
    fileIO: () => localFileIO,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return response({});
      }
      if (request.method === 'POST') {
        commits++;
        if (replacement) {
          current = replacement;
          return new Response(null, { status: 409 });
        }
        const commit = parseIcebergJson(request.body);
        assert.ok(commit.requirements.some((requirement) =>
          requirement.type === 'assert-current-schema-id'));
        current = applyTableCommit(
          current, commit.requirements, commit.updates,
        );
      }
      return response({
        metadata: current,
        'metadata-location': current.location + '/metadata/current.json',
      });
    },
  });
  return {
    catalog, local,
    commits: () => commits,
    replaceWith: (metadata) => { replacement = metadata; },
  };
}

test('binds and appends through a REST table', async (t) => {
  const { catalog, commits } = await fixture(t);
  const bound = bindTable(await catalog.loadTable(id), schema);
  const updated = await bound.append([{ id: 3n }], { format: 'avro' });
  assert.deepEqual(await Array.fromAsync(updated.scan()), [{ id: 3n }]);
  assert.equal(await updated.countRows({ filter: (row) => row.id === 3n }), 1n);
  assert.equal('aggregate' in updated, false);
  const where = { op: 'in', column: 'id', values: [3n] };
  const pending = updated.countRows({ where });
  const batches = updated.table.scanRowBatches({ where });
  const columns = catalog.scanColumns(id, { where });
  where.values[0] = 2n;
  assert.equal(await pending, 1n);
  assert.deepEqual(await Array.fromAsync(batches), [[{ id: 3n }]]);
  assert.deepEqual(await Array.fromAsync(columns), [
    { rowCount: 1, columns: { id: [3n] } },
  ]);
  assert.equal(commits(), 1);
});

test('each REST transaction write checks its own branch head', async t => {
  const { catalog, commits } = await fixture(t);
  const empty = { expectedSnapshotId: null };
  await assert.rejects(catalog.transaction(id, async tx => {
    await tx.append([{ id: 1n }], empty);
    await tx.append([{ id: 2n }], empty);
  }), { icebergCode: 'COMMIT_CONFLICT' });
  assert.equal(commits(), 0);
  await catalog.transaction(id, async tx => {
    await tx.append([{ id: 1n }], empty);
    await tx.append([{ id: 2n }], {
      expectedSnapshotId: tx.table.metadata['current-snapshot-id'],
    });
  });
  assert.equal(commits(), 1);
  assert.equal(await (await catalog.loadTable(id)).countRows(), 2n);
});

test('schema guards are captured before reading files or merge rows', async t => {
  const { catalog, local, commits } = await fixture(t);
  const rest = await catalog.loadTable(id);
  const where = { op: 'eq', column: 'id', value: 1n };
  const input = {
    [Symbol.iterator]() { assert.fail('stale schema reached the input'); },
  };
  for (const run of [
    (table, options) => table.appendFiles(input, options),
    (table, options) => table.appendManifests(input, options),
    (table, options) => table.overwriteFiles(where, input, options),
    (table, options) => table.mergeInto(input, { keys: ['id'], ...options }),
    (table, options) => table.updateWhere(where, { id: 2n }, options),
  ]) {
    const attempt = table => {
      const expectedSchema = structuredClone(schema);
      expectedSchema.fields[0].name = 'key';
      const pending = run(table, { expectedSchema });
      expectedSchema.fields[0].name = 'id';
      return pending;
    };
    for (const table of [local, rest]) {
      await assert.rejects(attempt(table), { icebergCode: 'SCHEMA_MISMATCH' });
    }
    await assert.rejects(catalog.transaction(id, attempt), {
      icebergCode: 'SCHEMA_MISMATCH',
    });
  }
  assert.equal(commits(), 0);
});

test('catalog capability checks use advertised REST endpoints', async () => {
  for (const [endpoints, expected] of [
    [undefined, [true, false, true]],
    [[], [false, false, false]],
    [[
      'POST /v1/{prefix}/namespaces/{namespace}/register',
      'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister',
      'POST /v1/{prefix}/transactions/commit',
    ], [true, true, true]],
  ]) {
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      fetch: async () => response({ endpoints }),
    });
    assert.deepEqual([
      isRegisterableCatalog(catalog), isUnregisterableCatalog(catalog),
      isTransactionalCatalog(catalog),
    ], expected);
  }
});

for (const transaction of [false, true]) {
  test(`checks schema on REST ${transaction ? 'transaction' : 'append'} retry`,
    async (t) => {
      const { catalog, local, commits, replaceWith } = await fixture(t);
      const bound = bindTable(await catalog.loadTable(id), schema);
      const renamed = await local.updateSchema((edit) =>
        edit.renameColumn('id', 'key'));
      replaceWith(renamed.metadata);
      const guard = structuredClone(schema);
      const write = transaction
        ? catalog.transaction(id, async (tx) => {
            await tx.append([{ id: 3n }], {
              format: 'avro', expectedSchema: guard,
            });
            guard.fields[0].name = 'key';
          }, { retries: 1 })
        : bound.append([{ id: 3n }], { format: 'avro', retries: 1 });
      await assert.rejects(write, { icebergCode: 'SCHEMA_MISMATCH' });
      assert.equal(commits(), 1);
    });
}

test('guarded REST appends check the observed head before staging', async t => {
  const { catalog, commits } = await fixture(t);
  const empty = bindTable(await catalog.loadTable(id), schema);
  const first = await empty.appendIfHeadUnchanged([{ id: 1n }]);
  const conflict = { icebergCode: 'COMMIT_CONFLICT' };
  await assert.rejects(empty.appendIfHeadUnchanged([{ id: 2n }]), conflict);
  await first.append([{ id: 3n }]);
  await assert.rejects(first.appendIfHeadUnchanged([{ id: 4n }]), conflict);
  assert.equal(commits(), 2);
  assert.deepEqual(await Array.fromAsync(first.scan()), [{ id: 1n }]);
  const latest = await first.refresh();
  const updated = await latest.appendIfHeadUnchanged([{ id: 5n }]);
  assert.deepEqual(
    (await Array.fromAsync(updated.scan(), row => row.id)).sort(),
    [1n, 3n, 5n],
  );
});

test('guarded REST appends follow the requested branch independently of main',
  async t => {
    const { catalog } = await fixture(t, async local => {
      const first = await local.append([{ id: 1n }]);
      return first.setRef('review', first.currentSnapshot()['snapshot-id']);
    });
    const observed = bindTable(await catalog.loadTable(id), schema);
    await observed.append([{ id: 2n }]);
    const branch = { branch: 'review' };
    const review = await observed.appendIfHeadUnchanged([{ id: 3n }], branch);
    await assert.rejects(
      observed.appendIfHeadUnchanged([{ id: 4n }], branch),
      { icebergCode: 'COMMIT_CONFLICT' },
    );
    const ids = async (table, ref) =>
      (await Array.fromAsync(table.scan({ ref }), row => row.id)).sort();
    assert.deepEqual(await ids(observed, 'review'), [1n]);
    assert.deepEqual(await ids(review, 'review'), [1n, 3n]);
    assert.deepEqual(await ids(review, 'main'), [1n, 2n]);
  });
