import assert from 'node:assert/strict';
import { access, cp, mkdtemp, readdir, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  RestCatalog,
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { SQLiteCatalog } from '../../dist/entrypoints/sql.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { openPuffin } from '../../dist/entrypoints/puffin.js';
import { decodeV4Manifest } from '../../dist/manifests/v4/codec.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import { wireMetadata } from '../../dist/metadata/schema/schema-json.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-locations-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

async function rows(table, options) {
  return (await Array.fromAsync(table.scan(options))).sort(
    (a, b) => a.id - b.id,
  );
}

test('a copied table is read-only by default', async (t) => {
  const root = await workspace(t);
  const from = join(root, 'before #1');
  const copy = join(root, 'copy');
  const original = await LocalTable.create(from, schema);
  await original.append([{ id: 1 }]);
  await cp(from, copy, { recursive: true });
  const listing = async (path) =>
    (await readdir(path, { recursive: true })).sort();
  const before = await listing(from);
  const table = await LocalTable.open(copy);
  assert.deepEqual(await rows(await table.refresh()), [{ id: 1 }]);
  const error = {
    icebergCode: 'INVALID_ARGUMENT',
    message: /read-only.*location/i,
  };
  await assert.rejects(table.append([{ id: 2 }]), error);
  await assert.rejects(table.updateProperties({ owner: 'test' }), error);
  await assert.rejects(table.transaction(async () => {}), error);
  await assert.rejects(table.removeOrphanFiles(), error);
  assert.deepEqual(await listing(from), before);
  assert.deepEqual(await listing(copy), before);
  const explicit = await LocalTable.open(copy, { allowLocationMismatch: true });
  const written = await (await explicit.refresh()).append([{ id: 3 }]);
  assert.deepEqual(await rows(written), [{ id: 1 }, { id: 3 }]);
  assert.deepEqual(await rows(await original.refresh()), [{ id: 1 }]);
});

test('a symlink with a separate data path stays writable', async (t) => {
  const root = await workspace(t);
  const from = join(root, 'before');
  const alias = join(root, 'alias');
  await LocalTable.create(from, schema, {
    properties: { 'write.data.path': join(root, 'separate') },
  });
  await symlink(from, alias, 'junction');
  const table = await LocalTable.open(pathToFileURL(alias));
  await table.append([{ id: 1 }]);
  assert.deepEqual(await rows(await LocalTable.open(from)), [{ id: 1 }]);
});

for (const formatVersion of [1, 2, 3]) {
  test(`v${formatVersion} changes its base without moving published files`,
    async (t) => {
    const root = await workspace(t);
    const from = join(root, 'before');
    const to = join(root, 'after');
    const initial = await LocalTable.create(from, schema, {
      formatVersion,
      properties: { 'write.data.path': 'files' },
    });
    const before = await initial.append([{ id: 1 }]);
    const original = before.metadata;
    const relocated = await before.updateLocation(to);
    assert.equal(relocated.metadata.location, pathToFileURL(to).href);
    assert.equal(relocated.metadata['table-uuid'], original['table-uuid']);
    assert.equal(
      relocated.metadata['current-snapshot-id'],
      original['current-snapshot-id'],
    );
    assert.deepEqual(relocated.metadata.snapshots, original.snapshots);
    assert.equal(
      (await LocalTable.open(from)).metadata.location,
      pathToFileURL(to).href,
    );
    assert.equal(
      (await before.refresh()).metadataLocation,
      relocated.metadataLocation,
    );
    await assert.rejects(before.updateLocation(join(root, 'stale')), {
      name: 'CommitConflictError',
    });
    const next = await relocated.append([{ id: 2 }]);
    assert.deepEqual(await rows(next), [{ id: 1 }, { id: 2 }]);
    assert.deepEqual(
      await rows(next, { snapshotId: original['current-snapshot-id'] }),
      [{ id: 1 }],
    );
    assert.match(
      next.metadata.snapshots.at(-1)['manifest-list'],
      /\/after\/metadata\//,
    );
    assert.equal((await readdir(join(to, 'files'))).length, 1);
    assert.equal((await readdir(join(from, 'files'))).length, 1);
  });
}

test(
  'catalog location changes publish a new pointer without replacing table identity',
  async (t) => {
    const root = await workspace(t);
    const catalog = await SQLiteCatalog.open(join(root, 'catalog.sqlite'), {
      warehouse: join(root, 'warehouse'),
    });
    t.after(() => catalog.close());
    const id = { namespace: ['example'], name: 'rows' };
    const initial = await catalog.createTable(id, schema, { formatVersion: 3 });
    const before = await initial.append([{ id: 1 }]);
    const target = pathToFileURL(
      join(root, 'warehouse', ...id.namespace, 'new location'),
    );
    const relocated = await before.updateLocation(target);
    const literal = 'file:' + decodeURIComponent(target.pathname);
    assert.ok(relocated.metadataLocation.startsWith(literal + '/metadata/'));
    assert.equal(
      (await catalog.loadTable(id)).metadataLocation,
      relocated.metadataLocation,
    );
    assert.equal(
      relocated.metadata['table-uuid'],
      before.metadata['table-uuid'],
    );
    assert.deepEqual(await rows(await relocated.append([{ id: 2 }])), [
      { id: 1 },
      { id: 2 },
    ]);
    assert.deepEqual(await rows(before), [{ id: 1 }]);
  },
);

test(
  'v4 location changes preserve nested manifests, deletion vectors, and historical reads',
  async (t) => {
    const root = await workspace(t);
    const from = join(root, 'before');
    const to = join(root, 'after');
    let table = await LocalTable.create(from, schema, { formatVersion: 4 });
    table = await table.append([{ id: 1 }, { id: 2 }]);
    const initial = table.metadata['current-snapshot-id'];
    const [task] = await table.planFiles();
    table = await table.deletePositions([
      { path: task.file.path, position: 0n },
    ]);
    const [beforeTask] = await table.planFiles();
    const [originalVector] = beforeTask.deletes;
    const originalPuffin = await openPuffin(
      await localFileIO.read(originalVector.file.path),
    );
    assert.equal(
      originalPuffin.blobs[0].properties['referenced-data-file'],
      task.file.path.slice(table.metadata.location.length + 1),
    );
    const before = table.metadata;
    const oldPaths = await readdir(from, { recursive: true });
    const relocated = await table.updateLocation(to);
    assert.deepEqual(
      relocated.metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
      before.snapshots.map((snapshot) => snapshot['snapshot-id']),
    );
    assert.equal(relocated.metadata['next-row-id'], before['next-row-id']);
    assert.ok(
      relocated.metadata.snapshots.every((snapshot) =>
        snapshot['root-manifest'].startsWith(
          pathToFileURL(to).href + '/metadata/',
        ),
      ),
    );
    const [planned] = await relocated.planFiles();
    assert.equal(planned.file.path, task.file.path);
    assert.ok(
      planned.deletes[0].file.path.startsWith(
        pathToFileURL(to).href + '/metadata/',
      ),
    );
    const copiedPuffin = await openPuffin(
      await localFileIO.read(planned.deletes[0].file.path),
    );
    assert.equal(
      copiedPuffin.blobs[0].properties['referenced-data-file'],
      task.file.path,
    );
    assert.deepEqual(
      await copiedPuffin.readBlob(0),
      await originalPuffin.readBlob(0),
    );
    assert.deepEqual(await rows(relocated), [{ id: 2 }]);
    assert.deepEqual(await rows(relocated, { snapshotId: initial }), [
      { id: 1 },
      { id: 2 },
    ]);
    assert.deepEqual(await rows(table), [{ id: 2 }]);
    const paths = await readdir(from, { recursive: true });
    for (const oldPath of oldPaths) {
      assert.ok(paths.includes(oldPath), oldPath);
    }
    const next = await (await LocalTable.open(from)).append([{ id: 3 }]);
    assert.deepEqual(await rows(next), [{ id: 2 }, { id: 3 }]);
    assert.equal((await readdir(join(to, 'data'))).length, 1);
  },
);

test(
  'relocates encrypted v4 metadata and keeps FILE values relative to the declared base',
  async (t) => {
    const root = await workspace(t);
    const from = join(root, 'before');
    const to = join(root, 'after');
    const attachment = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'attachment', required: false, type: 'file' },
      ],
    };
    const empty = await LocalTable.create(from, attachment, {
      formatVersion: 4,
      properties: { 'encryption.key-id': fixtureMasterKeyId },
    });
    let table = await empty.append(
      [{ id: 1, attachment: { uri: 'objects/example', size: 5n } }, { id: 2 }],
      { encryption },
    );
    const [task] = await table.planFiles({ encryption });
    table = await table.deletePositions(
      [{ path: task.file.path, position: 1n }],
      { encryption },
    );
    await assert.rejects(table.updateLocation(to), /encryption/i);
    const relocated = await table.updateLocation(to, { encryption });
    assert.notEqual(
      relocated.metadata.snapshots[0]['encrypted-key-metadata'],
      table.metadata.snapshots[0]['encrypted-key-metadata'],
    );
    const [planned] = await relocated.planFiles({ encryption });
    assert.ok(planned.deletes[0].file.keyMetadata);
    assert.match(
      planned.deletes[0].file.path,
      /\/after\/metadata\/relocated-dv-/,
    );
    assert.equal(await relocated.countRows({ encryption }), 1n);
    assert.equal(
      (await rows(relocated, { encryption }))[0].attachment.uri,
      pathToFileURL(to).href + '/objects/example',
    );
    assert.equal(
      (await rows(table, { encryption }))[0].attachment.uri,
      pathToFileURL(from).href + '/objects/example',
    );
  },
);

for (const layout of ['inline', 'leaf']) {
  test(`relocates v4 ${layout} after expiration removes a superseded vector`,
    async (t) => {
      const root = await workspace(t);
      const inline = layout === 'inline';
      let table = await LocalTable.create(join(root, 'before'), schema, {
        formatVersion: 4,
        ...(inline && {
          properties: { 'commit.v4.root-inline-max-files': '5' },
        }),
      });
      table = await table.append([{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }]);
      const [{ file }] = await table.planFiles();
      table = await table.deletePositions([{ path: file.path, position: 0n }]);
      if (!inline) {
        table = await table.updateWhere(
          { op: 'eq', column: 'id', value: 2 }, { id: 20 },
          { columnFiles: true },
        );
      }
      const [{ deletes: [previous] }] = await table.planFiles();
      table = await table.deletePositions([{ path: file.path, position: 2n }]);
      table = await table.expireSnapshots({
        olderThan: Date.now() + 1000, retainLast: 1, cleanupLevel: 'all',
      });
      await assert.rejects(access(new URL(previous.file.path)), {
        code: 'ENOENT',
      });
      assert.equal(table.metadata.snapshots.length, 1);

      async function changeRecord(table) {
        const path = table.metadata.snapshots[0]['root-manifest'];
        const { files } = await decodeV4Manifest(await localFileIO.read(path));
        return inline
          ? files.find(({ tracking }) => tracking.status === 3)?.tracking
          : files.find(({ tracking }) => tracking.replacedPositions)?.tracking;
      }
      const change = await changeRecord(table);
      assert.ok(change);
      const relocated = await table.updateLocation(join(root, 'after'));
      assert.deepEqual(await changeRecord(relocated), change);
      assert.deepEqual(await rows(relocated), inline
        ? [{ id: 2 }, { id: 4 }] : [{ id: 4 }, { id: 20 }]);
    });
}

test(
  'REST commits a standard set-location update pinned to table identity',
  async () => {
    let metadata = createMetadata('s3://warehouse/before', schema, {
      formatVersion: 3,
    });
    const uuid = metadata['table-uuid'];
    const to = 's3://warehouse/after';
    const id = { namespace: ['example'], name: 'rows' };
    let writes = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (request.method === 'POST') {
          writes++;
          assert.deepEqual(parseIcebergJson(request.body), {
            identifier: id,
            requirements: [{ type: 'assert-table-uuid', uuid }],
            updates: [{ action: 'set-location', location: to }],
          });
          metadata = { ...metadata, location: to };
        }
        return new Response(
          stringifyIcebergJson({
            metadata,
            'metadata-location': to + '/v2.metadata.json',
          }),
        );
      },
    });
    assert.equal((await catalog.updateLocation(id, to)).metadata.location, to);
    assert.equal((await catalog.updateLocation(id, to)).metadata.location, to);
    await assert.rejects(
      catalog.updateLocation(id, 'relative/location'),
      /absolute URI/,
    );
    metadata = {
      ...createMetadata(to, schema, { formatVersion: 4 }),
      'metadata-log': [
        { 'timestamp-ms': 1, 'metadata-file': 'metadata/older.json' },
      ],
    };
    await assert.rejects(
      catalog.updateLocation(id, 's3://warehouse/another'),
      /cannot preserve existing relative v4 paths/,
    );
    assert.equal(writes, 1);
  },
);

test(
  'REST rebases a populated v4 table onto copied relative files with a metadata pointer guard',
  async (t) => {
    const root = await workspace(t);
    const from = join(root, 'before');
    const to = join(root, 'after');
    let local = await LocalTable.create(from, schema, { formatVersion: 4 });
    local = await local.append([{ id: 1 }, { id: 2 }]);
    const [task] = await local.planFiles();
    local = await local.deletePositions([
      { path: task.file.path, position: 0n },
    ]);
    await cp(from, to, { recursive: true });
    let metadata = wireMetadata(local.metadata);
    let metadataLocation = local.metadataLocation;
    const oldPointer = metadataLocation;
    const location = pathToFileURL(to).href;
    const id = { namespace: ['example'], name: 'rows' };
    let fail = false;
    const fetch = async (url, request) => {
      if (url.pathname === '/v1/config') {
        return new Response('{}');
      }
      if (request.method === 'POST') {
        const { requirements, updates } = parseIcebergJson(request.body);
        const guard = requirements.find(
          (entry) => entry.type === 'assert-metadata-location',
        );
        assert.equal(guard.location, oldPointer);
        if (fail) {
          return new Response(
            JSON.stringify({
              error: { message: 'Metadata changed', code: 409 },
            }),
            { status: 409 },
          );
        }
        assert.deepEqual(updates, [{ action: 'set-location', location }]);
        metadata = { ...metadata, location };
        metadataLocation = location + '/metadata/rest.metadata.json';
      }
      return new Response(
        stringifyIcebergJson({
          metadata,
          'metadata-location': metadataLocation,
        }),
      );
    };
    const catalog = await RestCatalog.connect('http://catalog.invalid/', {
      allowLocalFileIO: true,
      fetch,
      metadataLocationGuard: (location) => ({
        type: 'assert-metadata-location',
        location,
      }),
    });
    await assert.rejects(
      catalog.updateLocation(id, location),
      /cannot preserve existing relative v4 paths/,
    );
    const unguarded = await RestCatalog.connect('http://catalog.invalid/', {
      fetch,
    });
    await assert.rejects(
      unguarded.updateLocation(id, location, { relativePaths: 'rebase' }),
      /atomic metadata location guard/,
    );
    fail = true;
    await assert.rejects(
      catalog.updateLocation(id, location, { relativePaths: 'rebase' }),
      /Metadata changed/,
    );
    fail = false;
    const rebased = await catalog.updateLocation(id, location, {
      relativePaths: 'rebase',
    });
    assert.equal(rebased.metadata.location, location);
    assert.equal(rebased.metadata['table-uuid'], local.metadata['table-uuid']);
    const open = await catalog.openTable(id);
    assert.deepEqual(await rows(open), [{ id: 2 }]);
    assert.match((await open.planFiles())[0].file.path, /\/after\/data\//);
  },
);
