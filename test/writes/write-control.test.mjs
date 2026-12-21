import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  CommitConflictError,
  LocalCommitUnknownError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import {
  parseIcebergJson,
  RestCatalog,
  RestCatalogError,
  RestCommitUnknownError,
} from '../../dist/index.js';
import {
  directory,
  files,
  json,
  rows,
  schema,
} from './write-control-fixture.mjs';

test(
  'local writes report cumulative staged bytes and can abort at the publication boundary',
  async (t) => {
    const path = await directory(t);
    const table = await LocalTable.create(path, schema);
    const original = await files(path);
    const controller = new AbortController();
    const reason = new Error('cancel before publication');
    const progress = [];
    await assert.rejects(
      table.append(rows, {
        maxRowsPerFile: 1,
        format: 'parquet',
        signal: controller.signal,
        async onProgress(event) {
          progress.push(event);
          if (event.phase === 'commit') {
            controller.abort(reason);
          }
        },
      }),
      (error) => error === reason,
    );
    assert.deepEqual(
      progress.map((event) => event.phase),
      ['file', 'file', 'file', 'file', 'commit'],
    );
    assert.deepEqual(
      progress.map((event) => event.filesWritten),
      [1, 2, 3, 4, 4],
    );
    assert.ok(
      progress
        .slice(1, 4)
        .every((event, i) => event.bytesWritten > progress[i].bytesWritten),
    );
    assert.equal(progress[4].bytesWritten, progress[3].bytesWritten);
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
    assert.deepEqual(await files(path), original);

    const committed = await table.append(rows, {
      format: 'parquet',
      maxRowsPerFile: 1,
    });
    const beforeRewrite = await files(path);
    const rewrite = new AbortController();
    await assert.rejects(
      committed.compact({
        selection: { rewriteAll: true },
        signal: rewrite.signal,
        onProgress(event) {
          if (event.phase === 'file') {
            rewrite.abort(reason);
          }
        },
      }),
      (error) => error === reason,
    );
    assert.deepEqual(await files(path), beforeRewrite);
    assert.equal(
      (await committed.refresh()).metadataLocation,
      committed.metadataLocation,
    );
  },
);

test(
  'a failed batched compaction removes files staged before its progress callback failed',
  async (t) => {
    const path = await directory(t);
    let table = await LocalTable.create(path, schema, { formatVersion: 2 });
    const original = Array.from({ length: 12 }, (_, index) => ({
      id: BigInt(index),
    }));
    table = await table.append(original);
    const before = await files(path);
    const failure = new Error('stop during a decoded batch');
    const progress = [];
    await assert.rejects(
      table.compact({
        selection: { rewriteAll: true },
        maxRowsPerFile: 3,
        onProgress(event) {
          progress.push(event.filesWritten);
          if (event.filesWritten === 2) {
            throw failure;
          }
        },
      }),
      (error) => error === failure,
    );
    assert.deepEqual(progress, [1, 2]);
    assert.deepEqual(await files(path), before);
    const latest = await table.refresh();
    assert.equal(latest.metadataLocation, table.metadataLocation);
    assert.deepEqual(await Array.fromAsync(latest.scan()), original);
  },
);

test(
  'local progress failures never retry or retain staged files as uncertain commits',
  async (t) => {
    const path = await directory(t);
    const table = await LocalTable.create(path, schema, {
      properties: { 'commit.retry.min-wait-ms': '0' },
    });
    const original = await files(path);
    for (const failure of [
      new CommitConflictError(),
      new LocalCommitUnknownError(table.metadataLocation, undefined),
    ]) {
      let attempts = 0;
      await assert.rejects(
        table.append(rows, {
          retries: 2,
          onProgress(event) {
            if (event.phase === 'commit') {
              attempts++;
              throw failure;
            }
          },
        }),
        (error) => error === failure,
      );
      assert.equal(attempts, 1);
      assert.deepEqual(await files(path), original);
    }
  },
);

test(
  'opt-in local row retries discard the failed attempt and rescan the new snapshot',
  async (t) => {
    const path = await directory(t);
    const table = await (
      await LocalTable.create(path, schema, {
        formatVersion: 2,
        properties: { 'commit.retry.min-wait-ms': '0' },
      })
    ).append([{ id: 1n }]);
    let attempt = 0;
    const failed = [];
    const seen = [];
    const result = await table.updateWhere(
      { op: 'gt', column: 'id', value: 0n },
      (row) => {
        seen.push(row.id);
        return { id: row.id + 10n };
      },
      {
        retries: 1,
        async onProgress(event) {
          if (attempt === 0 && event.phase === 'file') {
            failed.push(event.path);
          }
          if (event.phase === 'commit' && ++attempt === 1) {
            await table.append([{ id: 2n }]);
          }
        },
      },
    );
    assert.equal(attempt, 2);
    assert.equal(seen[0], 1n);
    assert.deepEqual(seen.slice(1).sort(), [1n, 2n]);
    const actual = await Array.fromAsync(result.scan());
    assert.deepEqual(actual.map((row) => row.id).sort(), [11n, 12n]);
    assert.ok(failed.length > 0);
    for (const file of failed) {
      await assert.rejects(localFileIO.read(file), { code: 'ENOENT' });
    }
  },
);

test(
  'row changes reject matching concurrent files and changed schemas',
  async (t) => {
    const path = await directory(t);
    const table = await (
      await LocalTable.create(path, schema, {
        formatVersion: 2,
        properties: { 'commit.retry.min-wait-ms': '0' },
      })
    ).append([{ id: 1n }]);
    let attempts = 0;
    await assert.rejects(
      table.deleteWhere(
        { op: 'eq', column: 'id', value: 1n },
        {
          async onProgress(event) {
            if (event.phase === 'commit' && ++attempts === 1) {
              await table.append([{ id: 1n }]);
            }
          },
        },
      ),
      CommitConflictError,
    );
    assert.equal(attempts, 1);
    const refreshed = await table.refresh();
    const extended = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'extra', type: 'string', required: false },
      ],
    };
    attempts = 0;
    await assert.rejects(
      refreshed.deleteWhere(
        { op: 'eq', column: 'id', value: 1n },
        {
          retries: 1,
          async onProgress(event) {
            if (event.phase === 'commit' && ++attempts === 1) {
              await refreshed.updateSchema(extended);
            }
          },
        },
      ),
      /Schema or partition spec changed during row change/,
    );
    assert.equal(attempts, 1);
    assert.equal(await (await refreshed.refresh()).countRows(), 2n);
  },
);

test(
  'REST progress errors cannot trigger conflict replay or uncertain retention',
  async (t) => {
    const path = await directory(t);
    const table = await LocalTable.create(path, schema, {
      properties: { 'commit.retry.min-wait-ms': '0' },
    });
    const original = await files(path);
    const identifier = { namespace: ['test'], name: 'writes' };
    let loads = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return json({});
        }
        assert.equal(request.method, 'GET');
        loads++;
        return json({
          metadata: table.metadata,
          'metadata-location': table.metadataLocation,
        });
      },
    });
    for (const failure of [
      new RestCatalogError(409, 'CommitFailedException', 'progress conflict'),
      new RestCommitUnknownError('progress unknown', undefined),
    ]) {
      let commits = 0;
      await assert.rejects(
        catalog.append(identifier, rows, {
          retries: 2,
          onProgress(event) {
            if (event.phase === 'commit') {
              commits++;
              throw failure;
            }
          },
        }),
        (error) => error === failure,
      );
      assert.equal(commits, 1);
      assert.deepEqual(await files(path), original);
    }
    assert.equal(loads, 2);
  },
);

test(
  'REST row retries use the refreshed ref and retain files when publication is unknown',
  async (t) => {
    const path = await directory(t);
    let table = await (
      await LocalTable.create(path, schema, {
        formatVersion: 2,
        properties: { 'commit.retry.min-wait-ms': '0' },
      })
    ).append([{ id: 1n }]);
    let metadata = structuredClone(table.metadata);
    const identifier = { namespace: ['test'], name: 'writes' };
    let posts = 0;
    let uncertain = false;
    const rejected = [];
    const retained = [];
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
        const acknowledge = () =>
          json({ metadata, 'metadata-location': table.metadataLocation });
        if (url.pathname === '/v1/config') {
          return json({});
        }
        if (request.method === 'GET') {
          return acknowledge();
        }
        posts++;
        if (uncertain) {
          return new Response(
            JSON.stringify({
              error: {
                type: 'CommitStateUnknownException',
                message: 'unconfirmed',
              },
            }),
            { status: 500 },
          );
        }
        if (posts === 1) {
          table = await table.append([{ id: 2n }]);
          metadata = structuredClone(table.metadata);
          return new Response(
            JSON.stringify({
              error: { type: 'CommitFailedException', message: 'conflict' },
            }),
            { status: 409 },
          );
        }
        const { requirements, updates } = parseIcebergJson(request.body);
        const requirement = requirements.find(
          (req) => req.type === 'assert-ref-snapshot-id',
        );
        assert.equal(
          BigInt(requirement['snapshot-id']),
          metadata['current-snapshot-id'],
        );
        const { snapshot } = updates.find(
          (update) => update.action === 'add-snapshot',
        );
        metadata.snapshots.push(snapshot);
        metadata['last-sequence-number'] = snapshot['sequence-number'];
        metadata['current-snapshot-id'] = snapshot['snapshot-id'];
        metadata.refs = {
          main: { type: 'branch', 'snapshot-id': snapshot['snapshot-id'] },
        };
        return acknowledge();
      },
    });
    const where = { op: 'gt', column: 'id', value: 0n };
    await catalog.updateWhere(
      identifier,
      where,
      (row) => ({ id: row.id + 10n }),
      {
        retries: 1,
        onProgress(event) {
          if (posts === 0 && event.phase === 'file') {
            rejected.push(event.path);
          }
        },
      },
    );
    assert.equal(posts, 2);
    assert.deepEqual(
      (await Array.fromAsync(catalog.scan(identifier)))
        .map((row) => row.id)
        .sort(),
      [11n, 12n],
    );
    assert.ok(rejected.length > 0);
    for (const path of rejected) {
      await assert.rejects(localFileIO.read(path), { code: 'ENOENT' });
    }
    uncertain = true;
    await assert.rejects(
      catalog.updateWhere(
        identifier,
        where,
        { id: 42n },
        {
          retries: 2,
          onProgress(event) {
            if (event.phase === 'file') {
              retained.push(event.path);
            }
          },
        },
      ),
      RestCommitUnknownError,
    );
    assert.equal(posts, 3);
    assert.ok(retained.length > 0);
    for (const path of retained) {
      assert.ok((await localFileIO.size(path)) > 0n);
    }
  },
);

test(
  'transaction-wide write progress still runs before starting the next data file',
  async (t) => {
    const table = await LocalTable.create(await directory(t), schema);
    const write = localFileIO.write;
    t.after(() => {
      localFileIO.write = write;
    });
    let started = 0;
    localFileIO.write = (location, bytes, signal) => {
      if (location.endsWith('.parquet')) {
        started++;
      }
      return write(location, bytes, signal);
    };
    const progress = [];
    await table.transaction(
      async (tx) => {
        await tx.table.append(rows, { maxRowsPerFile: 1 });
      },
      {
        onProgress(event) {
          if (event.phase === 'file' && event.path.endsWith('.parquet')) {
            progress.push(started);
          }
        },
      },
    );
    assert.deepEqual(progress, [1, 2]);
  },
);

test('append pins an empty or existing branch head', async (t) => {
  let table = await LocalTable.create(await directory(t), schema);
  table = await table.append([{ id: 1n }], { expectedSnapshotId: null });
  const firstSnapshotId = table.metadata['current-snapshot-id'];
  assert.ok(firstSnapshotId !== undefined && firstSnapshotId !== -1n);

  await assert.rejects(
    table.append([{ id: 2n }], { expectedSnapshotId: null }),
    (error) => error instanceof CommitConflictError,
  );
  table = await table.append([{ id: 2n }], {
    expectedSnapshotId: firstSnapshotId,
  });
  assert.equal(await table.countRows(), 2n);
});

test('REST append does not rebase a checkpoint onto a newer snapshot', async (t) => {
  const path = await directory(t);
  let table = await (
    await LocalTable.create(path, schema, {
      properties: { 'commit.retry.min-wait-ms': '0' },
    })
  ).append([{ id: 1n }]);
  let metadata = structuredClone(table.metadata);
  const expectedSnapshotId = metadata['current-snapshot-id'];
  const identifier = { namespace: ['test'], name: 'writes' };
  let posts = 0;
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return json({});
      }
      if (request.method === 'GET') {
        return json({ metadata, 'metadata-location': table.metadataLocation });
      }
      posts++;
      if (posts === 1) {
        table = await table.append([{ id: 2n }]);
        metadata = structuredClone(table.metadata);
        return new Response(
          JSON.stringify({
            error: {
              type: 'CommitFailedException',
              message: 'concurrent append advanced the table',
            },
          }),
          { status: 409 },
        );
      }
      assert.fail('append should stop after the expected snapshot changes');
    },
  });

  await assert.rejects(
    catalog.append(identifier, [{ id: 3n }], {
      expectedSnapshotId,
      retries: 1,
    }),
    (error) => error instanceof CommitConflictError,
  );
  assert.equal(posts, 1);
  assert.deepEqual(
    (await Array.fromAsync(table.scan()))
      .map((row) => row.id)
      .sort((left, right) => Number(left - right)),
    [1n, 2n],
  );
});

test('merge refuses a stale expected branch head', async (t) => {
  let table = await (
    await LocalTable.create(await directory(t), schema)
  ).append([{ id: 1n }]);
  const expectedSnapshotId = table.metadata['current-snapshot-id'];
  table = await table.append([{ id: 2n }]);

  await assert.rejects(
    table.mergeInto([{ id: 1n }], {
      keys: ['id'],
      expectedSnapshotId,
    }),
    (error) => error instanceof CommitConflictError,
  );
  assert.equal(await table.countRows(), 2n);
});
