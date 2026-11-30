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

async function start(t, formatVersion = 2) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-row-rebase-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const definition = formatVersion === 4
    ? schema
    : { ...schema, 'identifier-field-ids': [1] };
  return (await LocalTable.create(dir, definition, {
    formatVersion,
    properties: { 'commit.retry.min-wait-ms': '0' },
  })).append([{ id: 1n }]);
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
