import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { mockMethod } from '../runtime/helpers.mjs';
import {
  IcebergTable,
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { CommitConflictError } from '../../dist/entrypoints/table.js';
import { PartialCompactionError } from '../../dist/entrypoints/maintenance.js';
import { commitPartialCompaction } from
  '../../dist/maintenance/compaction/index.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { compare, createTable, row } from './compact-fixture.mjs';

test(
  'keeps successful compaction batches and reports the last commit on failure',
  async (t) => {
    let table = await createTable(t, 3);
    for (const id of [1, 2, 3]) {
      table = await table.append([row(id)]);
    }
    const selection = { rewriteAll: true, maxFileGroupInputFiles: 1 };
    const partialProgress = { maxCommits: 3 };
    const plan = await table.planCompaction({ selection });
    const failure = new Error('second batch failed');
    let attempts = 0;
    let committed;
    await assert.rejects(
      table.compact({
        selection,
        partialProgress,
        expectedSnapshotId: plan.snapshotId,
        onProgress(progress) {
          if (progress.phase === 'commit' && ++attempts === 2) {
            throw failure;
          }
        },
      }),
      (error) => {
        assert.ok(error instanceof PartialCompactionError);
        assert.equal(error.committedBatches, 1);
        assert.equal(error.cause, failure);
        committed = error.table;
        assert.equal(
          error.snapshotId,
          committed.metadata['current-snapshot-id'],
        );
        return true;
      },
    );
    assert.equal(attempts, 2);
    assert.equal(
      (await table.refresh()).metadataLocation,
      committed.metadataLocation,
    );
    const remaining = new Set(
      (await committed.planFiles()).map(({ file }) => file.path),
    );
    assert.equal(remaining.has(plan.groups[0].paths[0]), false);
    assert.ok(
      plan.groups.slice(1).every((group) => remaining.has(group.paths[0])),
    );
    assert.deepEqual(
      (await Array.fromAsync(committed.scan())).sort(compare),
      [1, 2, 3].map((id) => row(id)),
    );
    await assert.rejects(
      committed.transaction((tx) => tx.table.compact({ partialProgress })),
      /outside a transaction/,
    );
  },
);

test('validates partial compaction settings and propagates first-batch errors',
  async () => {
    const emptyPlan = {
      snapshotId: null,
      groups: [],
      inputFiles: 0,
      inputBytes: 0n,
      skippedFiles: 0,
      removedDeleteFiles: 0,
    };
    const plan = async () => emptyPlan;
    const unusedCommit = async () =>
      assert.fail('No batch should be committed');

    await assert.rejects(
      commitPartialCompaction({}, plan, unusedCommit),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      commitPartialCompaction({ partialProgress: { maxCommits: 0 } },
        plan, unusedCommit),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    assert.equal(await commitPartialCompaction({
      partialProgress: {},
      expectedSnapshotId: null,
    }, plan, unusedCommit), undefined);

    await assert.rejects(
      commitPartialCompaction({
        partialProgress: {},
        expectedSnapshotId: 1n,
      }, plan, unusedCommit),
      { icebergCode: 'COMMIT_CONFLICT' },
    );

    const failure = new Error('first batch failed');
    await assert.rejects(
      commitPartialCompaction({ partialProgress: {} }, async () => ({
        ...emptyPlan,
        groups: [{ paths: ['data.parquet'], inputBytes: 1n }],
      }), async () => {
        throw failure;
      }),
      failure,
    );
  },
);

test('commits at most the requested number of REST compaction batches', async (
  t) => {
  let original = await createTable(t, 2);
  for (const id of [1, 2, 3, 4, 5]) {
    original = await original.append([row(id)]);
  }
  let metadata = structuredClone(original.metadata);
  let metadataLocation = original.metadataLocation;
  let commits = 0;
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    fileIO: () => localFileIO,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return new Response('{}');
      }
      if (request.method === 'POST') {
        const changes = parseIcebergJson(request.body);
        const requirement = changes.requirements.find(
          (item) => item.type === 'assert-ref-snapshot-id',
        );
        assert.equal(
          BigInt(requirement['snapshot-id']),
          BigInt(metadata['current-snapshot-id']),
        );
        const snapshot = changes.updates.find(
          (item) => item.action === 'add-snapshot',
        ).snapshot;
        metadata = {
          ...metadata,
          snapshots: [...metadata.snapshots, snapshot],
          'current-snapshot-id': snapshot['snapshot-id'],
          'last-sequence-number': snapshot['sequence-number'],
          refs: {
            ...metadata.refs,
            main: { type: 'branch', 'snapshot-id': snapshot['snapshot-id'] },
          },
        };
        metadataLocation += `.${++commits}`;
        if (commits === 1) {
          metadata = {
            ...metadata,
            'default-spec-id': 1,
            'partition-specs': [
              ...metadata['partition-specs'],
              { 'spec-id': 1, fields: [] },
            ],
          };
        }
      }
      return new Response(
        stringifyIcebergJson({
          metadata,
          'metadata-location': metadataLocation,
        }),
      );
    },
  });
  const identifier = { namespace: ['test'], name: 'table' };
  const result = await catalog.compact(identifier, {
    selection: { rewriteAll: true, maxFileGroupInputFiles: 1 },
    partialProgress: { maxCommits: 2 },
  });
  assert.equal(commits, 2);
  assert.equal(
    result.metadata.snapshots.length,
    original.metadata.snapshots.length + 2,
  );
  const reader = IcebergTable.fromMetadataJson(
    stringifyIcebergJson(result.metadata),
    result.metadataLocation,
  );
  assert.ok((await reader.planFiles()).every((task) => task.specId === 0));
  assert.deepEqual(
    (await Array.fromAsync(catalog.scan(identifier))).sort(compare),
    [1, 2, 3, 4, 5].map((id) => row(id)),
  );
});

test('plans REST maintenance operations without publishing empty rewrites',
  async (t) => {
    const table = await createTable(t, 3);
    const identifier = { namespace: ['test'], name: 'table' };
    const requests = [];
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => localFileIO,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        requests.push([request.method, url.pathname]);
        if (request.method === 'GET') {
          return new Response(stringifyIcebergJson({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
          }));
        }
        throw new Error('An empty maintenance plan should not commit');
      },
    });

    assert.deepEqual((await catalog.planCompaction(identifier)).groups, []);
    const compacted = await catalog.compact(identifier);
    assert.equal(compacted.metadataLocation, table.metadataLocation);
    const positionDeletes = await catalog.rewritePositionDeleteFiles(
      identifier,
    );
    assert.equal(positionDeletes.metadataLocation, table.metadataLocation);
    const equalityDeletes = await catalog.convertEqualityDeletes(identifier);
    assert.equal(equalityDeletes.metadataLocation, table.metadataLocation);
    const metrics = await catalog.repairFileMetrics(identifier);
    assert.equal(metrics.table.metadataLocation, table.metadataLocation);
    const manifests = await catalog.rewriteManifests(identifier, {
      rewriteIf: () => false,
    });
    assert.equal(manifests.metadataLocation, table.metadataLocation);
    assert.ok(requests.length > 0);
    assert.ok(requests.every(([method]) => method === 'GET'));
  },
);

test('cleans staged files from earlier compaction groups on failure', async (
  t) => {
  let table = await createTable(t, 3);
  table = await table.append([row(1)]);
  table = await table.append([row(2, 'west')]);
  const data = join(table.directory, 'data');
  const before = (await readdir(data, { recursive: true })).sort();
  const failure = new Error('rewrite failed');
  await assert.rejects(
    table.compact({
      selection: { rewriteAll: true, maxFileGroupInputFiles: 1 },
      onProgress(progress) {
        if (progress.phase === 'file' && progress.filesWritten === 2) {
          throw failure;
        }
      },
    }),
    failure,
  );
  assert.deepEqual((await readdir(data, { recursive: true })).sort(), before);
  const reopened = await table.refresh();
  assert.equal(reopened.metadataLocation, table.metadataLocation);
});

test(
  'preserves a concurrent append when compaction loses the commit race',
  { timeout: 5_000 },
  async (t) => {
    let table = await createTable(t, 3);
    table = await table.append([row(1)]);
    table = await table.append([row(2)]);
    const outputStarted = Promise.withResolvers();
    const releaseOutput = Promise.withResolvers();
    t.after(() => releaseOutput.resolve());
    const originalWrite = localFileIO.write;
    let pauseOutput = true;
    mockMethod(t, localFileIO, 'write', async (path, bytes, signal) => {
      if (path.endsWith('.parquet') && pauseOutput) {
        pauseOutput = false;
        outputStarted.resolve();
        await releaseOutput.promise;
      }
      return originalWrite(path, bytes, signal);
    });

    const compacting = table.compact({
      selection: { rewriteAll: true },
      retries: 0,
    });
    const rejected = assert.rejects(compacting, CommitConflictError);
    await outputStarted.promise;
    const appended = await table.append([row(3)]);
    const expectedPaths = (await appended.planFiles())
      .map(({ file }) => file.path)
      .sort();
    releaseOutput.resolve();
    await rejected;

    const refreshed = await table.refresh();
    assert.equal(refreshed.metadataLocation, appended.metadataLocation);
    assert.deepEqual(
      (await Array.fromAsync(refreshed.scan())).sort(compare),
      [row(1), row(2), row(3)],
    );
    assert.deepEqual(
      (await refreshed.planFiles()).map(({ file }) => file.path).sort(),
      expectedPaths,
    );
  },
);

test(
  'stages compaction metadata early and preserves an existing output on write failure',
  { timeout: 5_000 },
  async (t) => {
    let table = await createTable(t, 3);
    table = await table.append([row(1)]);
    table = await table.append([row(2)]);
    const metadataDirectory = join(table.directory, 'metadata');
    const previousMetadata = (await readdir(metadataDirectory)).sort();
    const stagedManifest = Promise.withResolvers();
    const release = Promise.withResolvers();
    t.after(() => release.resolve());
    const originalWrite = localFileIO.write;
    const sentinel = Buffer.from('preexisting-compaction-output');
    let destination;
    mockMethod(t, localFileIO, 'write', async (path, bytes, signal) => {
      if (path.endsWith('.parquet')) {
        destination = path;
        await release.promise;
        await originalWrite(path, sentinel);
      } else if (path.endsWith('.avro')) {
        stagedManifest.resolve();
      }
      return originalWrite(path, bytes, signal);
    });

    const compacting = table.compact({ selection: { rewriteAll: true } });
    const rejected = assert.rejects(compacting, { code: 'EEXIST' });
    try {
      await Promise.race([
        stagedManifest.promise,
        compacting.then(() =>
          assert.fail('Compaction published before the data write'),
        ),
      ]);
      assert.equal(
        (await table.refresh()).metadataLocation,
        table.metadataLocation,
      );
    } finally {
      release.resolve();
      await rejected;
    }
    assert.deepEqual(await localFileIO.read(destination), sentinel);
    assert.deepEqual(
      (await readdir(metadataDirectory)).sort(),
      previousMetadata,
    );
    assert.deepEqual(
      (await Array.fromAsync((await table.refresh()).scan())).sort(compare),
      [row(1), row(2)],
    );
  },
);

for (const version of [2, 3]) {
  test(
    'stages v' +
      `${version}` +
      ' position deletes with their snapshot and preserves an existing ' +
      'delete file on failure',
    { timeout: 5_000 },
    async (t) => {
      let table = await createTable(t, version);
      table = await table.append([row(1), row(2)]);
      const [{ file }] = await table.planFiles();
      const metadataDirectory = join(table.directory, 'metadata');
      const previousMetadata = (await readdir(metadataDirectory)).sort();
      const stagedManifest = Promise.withResolvers();
      const release = Promise.withResolvers();
      t.after(() => release.resolve());
      const originalWrite = localFileIO.write;
      const sentinel = Buffer.from('preexisting-delete-file');
      let destination;
      mockMethod(t, localFileIO, 'write', async (path, bytes, signal) => {
        if (path.endsWith('-pos.parquet') || path.endsWith('.puffin')) {
          destination = path;
          await release.promise;
          await originalWrite(path, sentinel);
        } else if (path.endsWith('.avro')) {
          stagedManifest.resolve();
        }
        return originalWrite(path, bytes, signal);
      });

      const deleting = table.deletePositions([
        { path: file.path, position: 0n },
      ]);
      const rejected = assert.rejects(deleting, { code: 'EEXIST' });
      try {
        await Promise.race([
          stagedManifest.promise,
          deleting.then(() => assert.fail('Published before the delete file')),
        ]);
        assert.equal(
          (await table.refresh()).metadataLocation,
          table.metadataLocation,
        );
      } finally {
        release.resolve();
        await rejected;
      }
      assert.deepEqual(await localFileIO.read(destination), sentinel);
      assert.deepEqual(
        (await readdir(metadataDirectory)).sort(),
        previousMetadata,
      );
      assert.deepEqual(
        (await Array.fromAsync((await table.refresh()).scan())).sort(compare),
        [row(1), row(2)],
      );
    },
  );
}
