import assert from 'node:assert/strict';
import { access, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  RestCatalog,
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { applyTableCommit } from '../../dist/entrypoints/rest.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/io/local/file-io.js';

const identifier = { namespace: ['test'], name: 'events' };
const location = 'file:///warehouse/events';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function table() {
  return {
    ...createMetadata(location, schema, { formatVersion: 2 }),
    'current-snapshot-id': 3n,
    'last-sequence-number': 3n,
    snapshots: [1n, 2n, 3n].map((id) => ({
      'snapshot-id': id,
      'sequence-number': id,
      'timestamp-ms': Number(id),
      'manifest-list': location + '/metadata/snap-' + id + '.avro',
      ...(id > 1n && { 'parent-snapshot-id': id - 1n }),
    })),
    refs: { main: { type: 'branch', 'snapshot-id': 3n } },
  };
}

const version = (number) => location + '/metadata/v' + number + '.json';
const response = (metadata, number) => new Response(stringifyIcebergJson({
  metadata,
  'metadata-location': version(number),
}));

test('REST expiration retries when a concurrent tag pins a snapshot', async () => {
  const metadata = table();
  let revision = 1;
  const commits = [];
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return Response.json({});
      }
      if (request.method === 'GET') {
        return response(metadata, revision);
      }

      const commit = parseIcebergJson(request.body);
      const { requirements, updates } = commit;
      commits.push(commit);
      assert.equal(Object.hasOwn(commit, 'expected-metadata-location'), false);
      if (revision === 1) {
        metadata.refs.keep = { type: 'tag', 'snapshot-id': 1n };
        revision++;
      }
      const assertedRefs = new Map(requirements
        .filter(({ type }) => type === 'assert-ref-snapshot-id')
        .map(({ ref, 'snapshot-id': id }) => [ref, id]));
      if (Object.entries(metadata.refs).some(([name, ref]) =>
        assertedRefs.has(name) &&
        BigInt(assertedRefs.get(name)) !== BigInt(ref['snapshot-id']))) {
        return Response.json({
          error: { type: 'CommitFailedException', message: 'Stale metadata' },
        }, { status: 409 });
      }
      const ids = updates[0]['snapshot-ids'];
      const expiring = new Set(ids.map(BigInt));
      if (Object.values(metadata.refs).some((ref) =>
        expiring.has(ref['snapshot-id']))) {
        return Response.json({
          error: {
            type: 'CommitFailedException',
            message: 'Snapshot is pinned',
          },
        }, { status: 409 });
      }
      metadata.snapshots = metadata.snapshots.filter(
        (snapshot) => !expiring.has(snapshot['snapshot-id']),
      );
      return response(metadata, ++revision);
    },
  });
  const result = await catalog.expireSnapshots(identifier, {
    olderThan: 4, cleanupLevel: 'none',
  });
  assert.deepEqual(
    commits.map(({ requirements }) => requirements
      .filter(({ type }) => type === 'assert-ref-snapshot-id')
      .map(({ ref, 'snapshot-id': id }) => [ref, BigInt(id)])),
    [[['main', 3n]], [['main', 3n], ['keep', 1n]]],
  );
  assert.ok(commits.every(({ requirements }) =>
    requirements.some(({ type }) => type === 'assert-table-uuid')));
  assert.deepEqual(commits.map(({ updates }) => updates), [
    [{ action: 'remove-snapshots', 'snapshot-ids': [1, 2] }],
    [{ action: 'remove-snapshots', 'snapshot-ids': [2] }],
  ]);
  assert.equal(result.metadata.refs.keep['snapshot-id'], 1n);
  assert.deepEqual(
    result.metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
    [1n, 3n],
  );
});

test('REST expiration publishes snapshots without a metadata location guard',
  async () => {
    const metadata = table();
    let revision = 1;
    const commits = [];
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return Response.json({});
        }
        if (request.method === 'GET') {
          return response(metadata, revision);
        }
        const commit = parseIcebergJson(request.body);
        commits.push(commit);
        assert.equal(
          Object.hasOwn(commit, 'expected-metadata-location'), false,
        );
        Object.assign(
          metadata,
          applyTableCommit(metadata, commit.requirements, commit.updates),
        );
        return response(metadata, ++revision);
      },
    });
    const result = await catalog.expireSnapshots(identifier, {
      olderThan: 1, cleanupLevel: 'none',
    });
    assert.equal(result.metadata.snapshots.length, 3);
    const expired = await catalog.expireSnapshots(identifier, {
      olderThan: 4, cleanupLevel: 'none',
    });
    assert.deepEqual(
      expired.metadata.snapshots.map(({ 'snapshot-id': id }) => id), [3n],
    );
    assert.equal(commits.length, 1);
    assert.ok(commits[0].requirements.some(({ type, ref, 'snapshot-id': id }) =>
      type === 'assert-ref-snapshot-id' && ref === 'main' &&
      BigInt(id) === 3n));
  });

test('REST expiration removes files unique to expired snapshots when requested',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-expiration-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    let table = await LocalTable.create(root, schema, { formatVersion: 2 });
    table = await table.append([{ id: 1n }], { format: 'avro' });
    const [expiredFile] = await table.planFiles();
    table = await table.replacePartitions([{ id: 2n }], { format: 'avro' });
    const [retainedFile] = await table.planFiles();

    let metadata = table.metadata;
    let revision = 1;
    const response = () => new Response(stringifyIcebergJson({
      metadata,
      'metadata-location': pathToFileURL(
        join(root, 'metadata', `rest-${revision}.json`),
      ).href,
    }));
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return Response.json({});
        }
        if (request.method === 'GET') {
          return response();
        }
        const commit = parseIcebergJson(request.body);
        metadata = applyTableCommit(
          metadata,
          commit.requirements,
          commit.updates,
        );
        revision++;
        return response();
      },
    });

    const result = await catalog.expireSnapshots(identifier, {
      olderThan: Date.now() + 1_000, cleanupLevel: 'all',
    });
    assert.equal(result.metadata.snapshots.length, 1);
    await assert.rejects(access(fileURLToPath(expiredFile.file.path)), {
      code: 'ENOENT',
    });
    await access(fileURLToPath(retainedFile.file.path));
  });

test('REST expiration tolerates files removed by another writer', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-expiration-race-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  let table = await LocalTable.create(root, schema, { formatVersion: 2 });
  table = await table.append([{ id: 1n }], { format: 'avro' });
  const [expiredFile] = await table.planFiles();
  table = await table.replacePartitions([{ id: 2n }], { format: 'avro' });
  const [retainedFile] = await table.planFiles();

  let metadata = table.metadata;
  let revision = 1;
  const response = () => new Response(stringifyIcebergJson({
    metadata,
    'metadata-location': pathToFileURL(
      join(root, 'metadata', `rest-${revision}.json`),
    ).href,
  }));
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return Response.json({});
      }
      if (request.method === 'GET') {
        return response();
      }
      const commit = parseIcebergJson(request.body);
      await rm(fileURLToPath(expiredFile.file.path), { force: true });
      metadata = applyTableCommit(
        metadata,
        commit.requirements,
        commit.updates,
      );
      revision++;
      return response();
    },
  });

  const result = await catalog.expireSnapshots(identifier, {
    olderThan: Date.now() + 1_000,
    cleanupLevel: 'all',
    signal: new AbortController().signal,
  });
  assert.equal(result.metadata.snapshots.length, 1);
  await assert.rejects(access(fileURLToPath(expiredFile.file.path)), {
    code: 'ENOENT',
  });
  await access(fileURLToPath(retainedFile.file.path));
});

test('REST expiration reports files that could not be deleted', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-expiration-error-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  let table = await LocalTable.create(root, schema, { formatVersion: 2 });
  table = await table.append([{ id: 1n }], { format: 'avro' });
  const [expiredFile] = await table.planFiles();
  table = await table.replacePartitions([{ id: 2n }], { format: 'avro' });

  let metadata = table.metadata;
  let revision = 1;
  const response = () => new Response(stringifyIcebergJson({
    metadata,
    'metadata-location': pathToFileURL(
      join(root, 'metadata', `rest-${revision}.json`),
    ).href,
  }));
  const failingIO = {
    ...localFileIO,
    async delete() {
      throw new Error('Storage unavailable');
    },
  };
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    fileIO: () => failingIO,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return Response.json({});
      }
      if (request.method === 'GET') {
        return response();
      }
      const commit = parseIcebergJson(request.body);
      metadata = applyTableCommit(
        metadata,
        commit.requirements,
        commit.updates,
      );
      revision++;
      return response();
    },
  });

  await assert.rejects(
    catalog.expireSnapshots(identifier, {
      olderThan: Date.now() + 1_000, cleanupLevel: 'all',
    }),
    (error) => {
      assert.equal(error.icebergCode, 'SNAPSHOT_CLEANUP_INCOMPLETE');
      assert.ok(error.pendingFiles.length > 0);
      return true;
    },
  );
  await access(fileURLToPath(expiredFile.file.path));
});

test('REST expiration stops cleanup when the commit has no usable pointer',
  async (t) => {
    for (const committedLocation of ['', undefined]) {
      const root = await mkdtemp(
        join(tmpdir(), 'iceberg-rest-expiration-pointer-'),
      );
      t.after(() => rm(root, { recursive: true, force: true }));
      let table = await LocalTable.create(root, schema, { formatVersion: 2 });
      table = await table.append([{ id: 1n }], { format: 'avro' });
      const [expiredFile] = await table.planFiles();
      table = await table.replacePartitions([{ id: 2n }], { format: 'avro' });

      let metadata = table.metadata;
      let revision = 1;
      const response = (metadataLocation) => new Response(
        stringifyIcebergJson({
          metadata,
          ...(metadataLocation !== undefined && {
            'metadata-location': metadataLocation,
          }),
        }),
      );
      const catalog = await RestCatalog.connect('https://catalog.invalid', {
        allowLocalFileIO: true,
        async fetch(url, request) {
          if (url.pathname === '/v1/config') {
            return Response.json({});
          }
          if (request.method === 'GET') {
            return response(pathToFileURL(
              join(root, 'metadata', `rest-${revision}.json`),
            ).href);
          }
          const commit = parseIcebergJson(request.body);
          metadata = applyTableCommit(
            metadata,
            commit.requirements,
            commit.updates,
          );
          revision++;
          return response(committedLocation);
        },
      });

      await assert.rejects(
        catalog.expireSnapshots(identifier, {
          olderThan: Date.now() + 1_000,
          cleanupLevel: 'all',
        }),
        (error) => {
          assert.equal(error.icebergCode, 'SNAPSHOT_CLEANUP_INCOMPLETE');
          assert.ok(error.errors.length > 0);
          return true;
        },
      );
      await access(fileURLToPath(expiredFile.file.path));
    }
  },
);

test('REST snapshot reference methods publish changes and preserve no-ops',
  async () => {
    let metadata = table();
    let revision = 1;
    const commits = [];
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return Response.json({});
        }
        if (request.method === 'GET') {
          return response(metadata, revision);
        }
        const commit = parseIcebergJson(request.body);
        commits.push(commit);
        metadata = applyTableCommit(
          metadata,
          commit.requirements,
          commit.updates,
        );
        return response(metadata, ++revision);
      },
    });

    const created = await catalog.createRef(
      identifier,
      'audit',
      1n,
      'branch',
    );
    assert.equal(created.metadata.refs.audit['snapshot-id'], 1n);
    const commitCount = commits.length;
    await catalog.createRef(identifier, 'audit', 1n, 'branch', true);
    assert.equal(commits.length, commitCount);

    await catalog.setRef(
      identifier,
      'release',
      2n,
      'tag',
      { maxRefAgeMs: 500n },
    );
    const fastForwarded = await catalog.fastForwardBranch(
      identifier,
      'audit',
      'main',
    );
    assert.equal(fastForwarded.metadata.refs.audit['snapshot-id'], 3n);

    const renamed = await catalog.renameBranch(identifier, 'audit', 'review');
    assert.equal(renamed.metadata.refs.audit, undefined);
    assert.equal(renamed.metadata.refs.review['snapshot-id'], 3n);

    const rolledBack = await catalog.rollbackToTime(identifier, 3);
    assert.equal(rolledBack.metadata['current-snapshot-id'], 2n);
    const restored = await catalog.setCurrentSnapshot(identifier, 3n);
    assert.equal(restored.metadata['current-snapshot-id'], 3n);
    const earlier = await catalog.rollback(identifier, 1n);
    assert.equal(earlier.metadata['current-snapshot-id'], 1n);

    const withoutTag = await catalog.removeRef(identifier, 'release');
    assert.equal(withoutTag.metadata.refs.release, undefined);
    const withoutBranch = await catalog.removeRef(identifier, 'review');
    assert.equal(withoutBranch.metadata.refs.review, undefined);
    assert.ok(commits.length >= 8);
  });

test('REST expiration preserves concurrent branch', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-expiration-race-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  let table = await LocalTable.create(root, schema, { formatVersion: 2 });
  table = await table.append([{ id: 1n }], { format: 'avro' });
  const [expiredFile] = await table.planFiles();
  table = await table.replacePartitions([{ id: 2n }], { format: 'avro' });

  let metadata = table.metadata;
  let revision = 1;
  const response = () => new Response(stringifyIcebergJson({
    metadata,
    'metadata-location': pathToFileURL(
      join(root, 'metadata', `rest-${revision}.json`),
    ).href,
  }));
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return Response.json({});
      }
      if (request.method === 'GET') {
        return response();
      }
      const commit = parseIcebergJson(request.body);
      table = await table.setRef('dev', metadata.snapshots[0]['snapshot-id']);
      table = await table.append([{ id: 3n }], { branch: 'dev', format: 'avro' });
      metadata = table.metadata;
      metadata = applyTableCommit(
        metadata,
        commit.requirements,
        commit.updates,
      );
      revision++;
      return response();
    },
  });

  const result = await catalog.expireSnapshots(identifier, {
    olderThan: Date.now() + 1_000,
    cleanupLevel: 'all',
    signal: new AbortController().signal,
  });
  assert.deepEqual(result.metadata.refs.dev, table.metadata.refs.dev);
  await access(fileURLToPath(expiredFile.file.path));
  const rows = await Array.fromAsync(table.scan({ ref: 'dev' }));
  assert.deepEqual(rows.map((row) => row.id).sort(), [1n, 3n]);
});
