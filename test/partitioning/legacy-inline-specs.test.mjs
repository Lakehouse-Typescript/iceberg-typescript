import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { encodeManifestList, readManifestList }
  from '../../dist/entrypoints/manifests.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  IcebergTable, RestCatalog, parseIcebergJson, stringifyIcebergJson,
} from '../../dist/index.js';
import { legacyManifest } from './legacy-manifest-spec-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'value', type: 'int', required: true },
  ],
};
const first = {
  'source-id': 1, 'field-id': 1000, name: 'p', transform: 'identity',
};
const second = {
  'source-id': 2, 'field-id': 1001, name: 'q', transform: 'identity',
};
const id = { namespace: ['test'], name: 'legacy' };

async function legacyMetadata(table, withoutSpecIds) {
  const metadata = structuredClone(table.metadata);
  const specs = new Map(metadata['partition-specs'].map((spec) => [
    spec['spec-id'], spec,
  ]));
  delete metadata['partition-specs'];
  delete metadata['default-spec-id'];
  delete metadata['last-partition-id'];
  for (const field of metadata['partition-spec']) {
    delete field['field-id'];
  }
  const paths = new Map();
  for (const snapshot of metadata.snapshots) {
    const bytes = await readFile(new URL(snapshot['manifest-list']));
    const manifests = readManifestList(bytes);
    snapshot.manifests = manifests.map(({ path }) => path);
    delete snapshot['manifest-list'];
    for (const { path, partitionSpecId } of manifests) {
      paths.set(path, partitionSpecId);
    }
  }
  if (withoutSpecIds) {
    for (const [path, specId] of paths) {
      const url = new URL(path);
      const bytes = await readFile(url);
      await writeFile(url, legacyManifest(bytes, specs.get(specId)));
    }
  }
  return stringifyIcebergJson(metadata);
}

async function scanLegacyRest(json, metadataLocation) {
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, request) {
      assert.equal(request.method, 'GET');
      if (url.pathname === '/v1/config') {
        return Response.json({
          endpoints: [
            'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
          ],
        });
      }
      return new Response(`{"metadata":${json},
        "metadata-location":${JSON.stringify(metadataLocation)}}`);
    },
  });
  return Array.fromAsync(catalog.scan(id, {
    columns: ['_spec_id', '_partition'],
    where: { op: 'eq', column: 'id', value: 1 },
  }));
}

async function legacyRestWriter(table, metadata, commits, conflict = false) {
  const specs = table.metadata['partition-specs'];
  const defaultId = table.metadata['default-spec-id'];
  let state = metadata;
  return RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return Response.json({});
      }
      if (request.method === 'POST') {
        const { requirements, updates } = parseIcebergJson(request.body);
        commits.push(requirements.find(({ type }) =>
          type === 'assert-default-spec-id'));
        if (conflict) {
          conflict = false;
          return Response.json({ error: {
            message: 'Retry this commit', type: 'CommitFailedException',
            code: 409,
          } }, { status: 409 });
        }
        const { snapshot } = updates.find(({ action }) =>
          action === 'add-snapshot');
        const manifestList = new URL(snapshot['manifest-list']);
        for (const { partitionSpecId } of readManifestList(
          await readFile(manifestList),
        )) {
          assert.ok(specs.some((spec) => spec['spec-id'] === partitionSpecId));
        }
        const head = snapshot['snapshot-id'];
        state = {
          ...state,
          snapshots: [...state.snapshots, snapshot],
          'current-snapshot-id': head,
          'partition-specs': specs,
          'default-spec-id': defaultId,
          refs: { main: { type: 'branch', 'snapshot-id': head } },
        };
      }
      return new Response(stringifyIcebergJson({
        metadata: state, 'metadata-location': table.metadataLocation,
      }));
    },
  });
}

async function verifyLegacyRestWrites(table, dir, json, withoutSpecIds) {
  const metadata = parseIcebergJson(json);
  const commits = [];
  const row = { id: 3, value: 300 };
  const where = { op: 'eq', column: 'id', value: 1 };
  const unknown = await legacyRestWriter(table, metadata, commits);
  const before = (await readdir(dir, { recursive: true })).sort();
  await assert.rejects(unknown.append(id, [row]), /current spec ID/);
  await assert.rejects(unknown.deleteWhere(id, where), /current spec ID/);
  await assert.rejects(unknown.transaction(id, (tx) => tx.append([row])),
    /current spec ID/);
  assert.equal(await unknown.countRows(id), 2n);
  assert.deepEqual((await readdir(dir, { recursive: true })).sort(), before);
  assert.deepEqual(commits, []);

  const specId = table.metadata['default-spec-id'];
  const confirmed = { ...metadata, 'default-spec-id': specId };
  if (withoutSpecIds) {
    const catalog = await legacyRestWriter(table, confirmed, commits);
    await assert.rejects(catalog.append(id, [row]), /IDs for retained/);
    assert.deepEqual(commits, []);
    return;
  }
  for (const [operation, expected, conflict] of [
    [(catalog) => catalog.append(id, [row], { retries: 1 }), [1, 2, 3], true],
    [(catalog) => catalog.deleteWhere(id, where), [2]],
    [(catalog) => catalog.transaction(id, (tx) => tx.append([row])), [1, 2, 3]],
  ]) {
    const catalog = await legacyRestWriter(table, confirmed, commits, conflict);
    await operation(catalog);
    const rows = await Array.fromAsync(catalog.scan(id));
    assert.deepEqual(rows.map(({ id }) => id).sort(), expected);
  }
  assert.deepEqual(commits, Array(4).fill({
    type: 'assert-default-spec-id', 'default-spec-id': specId,
  }));
}

test('REST appends to an original V1 single-spec table', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-inline-rest-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const created = await LocalTable.create(dir, schema, {
    formatVersion: 1, partitionSpec: { 'spec-id': 0, fields: [first] },
  });
  const table = await created.append([{ id: 1, value: 100 }]);
  const metadata = parseIcebergJson(await legacyMetadata(table, true));
  const commits = [];
  const catalog = await legacyRestWriter(table, metadata, commits);
  await catalog.append(id, [{ id: 2, value: 200 }]);
  assert.equal(await catalog.countRows(id), 2n);
  assert.deepEqual(commits, [{
    type: 'assert-default-spec-id', 'default-spec-id': 0,
  }]);
});

for (const withoutSpecIds of [false, true]) {
  test(`recovers v1 inline partition evolution with ${withoutSpecIds
    ? 'implicit' : 'explicit'} manifest spec IDs`, async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-inline-specs-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 1,
      partitionSpec: { 'spec-id': 3, fields: [first] },
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    table = await table.append([{ id: 1, value: 100 }], { format: 'avro' });
    const old = table.metadata['current-snapshot-id'];
    table = await table.updatePartitionSpec([first, second]);
    table = await table.append([{ id: 2, value: 200 }], { format: 'avro' });

    const specId = withoutSpecIds ? 0 : 3;
    const json = await legacyMetadata(table, withoutSpecIds);
    const legacy = IcebergTable.fromMetadataJson(json, table.metadataLocation);
    assert.deepEqual(
      (await legacy.planFiles()).map(({ specId }) => specId).sort(),
      [specId, specId + 1],
    );
    assert.deepEqual(
      await Array.fromAsync(legacy.scan({
        where: { op: 'eq', column: 'id', value: 1 },
      })),
      [{ id: 1, value: 100 }],
    );
    assert.deepEqual(
      await Array.fromAsync(legacy.scanAppends({ fromSnapshotExclusive: old })),
      [{ id: 2, value: 200 }],
    );

    assert.deepEqual(await scanLegacyRest(json, table.metadataLocation), [
      { _spec_id: specId, _partition: { p: 1, q: null } },
    ]);
    await verifyLegacyRestWrites(table, dir, json, withoutSpecIds);

    await writeFile(new URL(table.metadataLocation), json);
    table = await LocalTable.open(dir);
    if (withoutSpecIds) {
      table = await table.upgrade(2);
    }
    table = await table.append([{ id: 3, value: 300 }]);
    const published = await LocalTable.open(dir);
    assert.equal(published.metadata['partition-specs'].length, 2);
    assert.equal(published.metadata['default-spec-id'], specId + 1);
    assert.equal(published.metadata['last-partition-id'], 1001);
    table = await table.upgrade(2);
    table = await table.append([{ id: 4, value: 400 }]);
    const reopened = await LocalTable.open(dir);
    const rows = await Array.fromAsync(reopened.scan());
    assert.deepEqual(rows.map(({ id }) => id).sort(), [1, 2, 3, 4]);
    assert.deepEqual(
      await Array.fromAsync(table.scan({ snapshotId: old })),
      [{ id: 1, value: 100 }],
    );
  });
}

async function legacyListedTable(t, mixed = false) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-listed-specs-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let table = await LocalTable.create(dir, schema, {
    formatVersion: 1,
    partitionSpec: { 'spec-id': 0, fields: [first] },
    properties: { 'commit.manifest-merge.enabled': 'false' },
  });
  table = await table.append([{ id: 1, value: 100 }], { format: 'avro' });
  table = await table.updatePartitionSpec([first, second]);
  table = await table.append([{ id: 2, value: 200 }], { format: 'avro' });
  const metadata = structuredClone(table.metadata);
  delete metadata['partition-specs'];
  delete metadata['default-spec-id'];
  delete metadata['last-partition-id'];
  const [old] = metadata.snapshots;
  const history = old['manifest-list'];
  if (mixed) {
    old.manifests = readManifestList(await readFile(new URL(history)))
      .map(({ path }) => path);
    delete old['manifest-list'];
  }
  await writeFile(
    new URL(table.metadataLocation), stringifyIcebergJson(metadata),
  );
  return { dir, table, metadata, history };
}

for (const mixed of [false, true]) {
  const layout = mixed ? 'mixed' : 'listed';
  test(`recovers v1 spec history across ${layout} snapshots`,
    async (t) => {
      const { dir, table, metadata } = await legacyListedTable(t, mixed);
      const snapshotId = metadata.snapshots[0]['snapshot-id'];
      const scan = async (current) => {
        const rows = await Array.fromAsync(current.scan());
        assert.deepEqual(rows.map(({ id }) => id).sort(), [1, 2]);
        assert.deepEqual(await Array.fromAsync(current.scan({
          snapshotId, where: { op: 'eq', column: 'id', value: 1 },
        })), [{ id: 1, value: 100 }]);
      };
      await scan(await LocalTable.open(dir));
      const upgraded = await (await LocalTable.open(dir)).upgrade(2);
      assert.equal(upgraded.metadata['format-version'], 2);
      assert.equal(upgraded.metadata['default-spec-id'], 1);
      assert.deepEqual(upgraded.metadata['partition-specs'].map(
        (spec) => spec['spec-id'],
      ), [0, 1]);
      assert.notEqual(upgraded.metadataLocation, table.metadataLocation);
      await scan(await LocalTable.open(dir));
    });
}

test('v1 head scans skip historical lists and upgrades verify retained history',
  async (t) => {
    const { dir, table, history } = await legacyListedTable(t);
    await rm(new URL(history));
    const opened = await LocalTable.open(dir);
    assert.equal((await Array.fromAsync(opened.scan())).length, 2);
    await assert.rejects(opened.upgrade(2), (error) => {
      assert.equal(error.icebergCode, 'FILE_NOT_FOUND');
      assert.equal(error.cause.code, 'ENOENT');
      return true;
    });
    assert.equal(
      (await opened.refresh()).metadataLocation, table.metadataLocation,
    );
  });

test('v1 inline scans only open manifests for the selected snapshot',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-inline-history-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 1,
      partitionSpec: { 'spec-id': 0, fields: [first] },
    });
    table = await table.append([{ id: 1, value: 100 }], { format: 'avro' });
    table = await table.replacePartitions([{ id: 1, value: 200 }], {
      format: 'avro',
    });
    const json = await legacyMetadata(table, true);
    const [old, head] = parseIcebergJson(json).snapshots;
    const [missing] = old.manifests;
    assert.ok(!head.manifests.includes(missing));
    await writeFile(new URL(table.metadataLocation), json);
    await rm(new URL(missing));

    const opened = await LocalTable.open(dir);
    assert.deepEqual(await Array.fromAsync(opened.scan()), [
      { id: 1, value: 200 },
    ]);
    assert.deepEqual(await scanLegacyRest(json, table.metadataLocation), [
      { _spec_id: 0, _partition: { p: 1 } },
    ]);
    await assert.rejects(opened.planFiles({ snapshotId: old['snapshot-id'] }),
      { code: 'ENOENT' });
    await assert.rejects(opened.upgrade(2), { code: 'ENOENT' });
    assert.equal((await opened.refresh()).metadataLocation,
      table.metadataLocation);
  });

test('REST rejects an upgrade that needs a repaired v1 spec map', async (t) => {
  const { table, metadata } = await legacyListedTable(t);
  metadata['default-spec-id'] = 1;
  const catalog = await legacyRestWriter(table, metadata, []);
  await assert.rejects(catalog.upgrade(id, 2), /publish the legacy spec map/);
  assert.equal((await catalog.loadTable(id)).metadata['format-version'], 1);
});


test('rejects a v1 upgrade when a manifest list disagrees with its header',
  async (t) => {
    const { dir, table, metadata, history } = await legacyListedTable(t);
    const [oldManifest] = readManifestList(await readFile(new URL(history)));
    for (const snapshot of metadata.snapshots) {
      const location = new URL(snapshot['manifest-list']);
      const manifests = readManifestList(await readFile(location));
      for (const manifest of manifests) {
        if (manifest.path === oldManifest.path) {
          manifest.partitionSpecId = 8;
        }
      }
      await writeFile(location, encodeManifestList(
        1, snapshot['snapshot-id'], snapshot['parent-snapshot-id'],
        0n, manifests,
      ));
    }
    const opened = await LocalTable.open(dir);
    await assert.rejects(opened.upgrade(2), /spec ID disagrees with its list/);
    assert.equal(
      (await opened.refresh()).metadataLocation, table.metadataLocation,
    );
  });
