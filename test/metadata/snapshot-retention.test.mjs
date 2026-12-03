import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  RestCatalog,
  RestCommitUnknownError,
  parseMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { planSnapshotExpiration } from '../../dist/entrypoints/maintenance.js';
import { create, read, row, schema } from './snapshot-refs-fixture.mjs';

test('validates retention while parsing v2 snapshot references', async (t) => {
  const table = await (await create(t, 2)).append([row(1)]);
  const metadata = structuredClone(table.metadata);
  const id = metadata['current-snapshot-id'];
  const parseRef = (ref, name = 'review') =>
    parseMetadata(stringifyIcebergJson({
      ...metadata,
      refs: {
        ...metadata.refs, [name]: { 'snapshot-id': id, type: 'branch', ...ref },
      },
    }));
  for (const ref of [
    { 'min-snapshots-to-keep': 0 },
    { 'min-snapshots-to-keep': 2 ** 31 },
    { 'max-snapshot-age-ms': 0 },
    { 'max-ref-age-ms': -1 },
    { type: 'tag', 'max-snapshot-age-ms': 1 },
    { type: 'tag', 'min-snapshots-to-keep': 1 },
  ]) {
    assert.throws(() => parseRef(ref), { icebergCode: 'INVALID_METADATA' });
  }
  assert.throws(() => parseRef({ 'max-ref-age-ms': 0 }, 'main'), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.equal(parseRef({ 'max-ref-age-ms': 1 }, 'main').refs.main[
    'max-ref-age-ms'
  ], 1n);
  const tag = parseRef({
    type: 'tag', 'max-ref-age-ms': 9_007_199_254_740_993n,
  });
  assert.equal(tag.refs.review['max-ref-age-ms'], 9_007_199_254_740_993n);
  assert.equal(parseRef({ 'min-snapshots-to-keep': null }).refs.review.type,
    'branch');
});

test(
  'REST expiry removes retained-history metadata against a guarded revision',
  async (t) => {
    let table = await create(t);
    table = await table.append([row(1)]);
    const old = table.metadata['current-snapshot-id'];
    table = await table.setRef('short_lived', old, 'tag', { maxRefAgeMs: 1n });
    table = await table.append([row(2)]);
    const head = table.metadata['current-snapshot-id'];
    const now = table.metadata['last-updated-ms'] + 100;
    const options = { olderThan: now, now, cleanupLevel: 'none' };
    const files = await readdir(join(table.directory, 'data'));
    let posts = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      metadataLocationGuard: (location) => ({
        type: 'assert-metadata-location',
        location,
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (request.method === 'GET') {
          assert.equal(url.searchParams.get('snapshots'), 'all');
        } else {
          posts++;
          const { requirements, updates } = parseIcebergJson(request.body);
          assert.equal(requirements[0].type, 'assert-table-uuid');
          assert.equal(
            requirements[0].uuid,
            table.metadata['table-uuid'],
          );
          assert.ok(requirements.some(({ type, ref, 'snapshot-id': id }) =>
            type === 'assert-ref-snapshot-id' && ref === 'main' &&
            id === head));
          assert.ok(requirements.some(({ type, ref, 'snapshot-id': id }) =>
            type === 'assert-ref-snapshot-id' && ref === 'short_lived' &&
            id === old));
          assert.ok(requirements.some(({ type, location: guardedLocation }) =>
            type === 'assert-metadata-location' &&
            guardedLocation === table.metadataLocation));
          assert.deepEqual(
            updates.map((update) =>
              update.action === 'remove-snapshots'
                ? {
                    ...update,
                    'snapshot-ids': update['snapshot-ids'].map(BigInt),
                  }
                : update,
            ),
            [
              { action: 'remove-snapshot-ref', 'ref-name': 'short_lived' },
              { action: 'remove-snapshots', 'snapshot-ids': [old] },
            ],
          );
          table = await table.expireSnapshots(options);
        }
        return new Response(
          stringifyIcebergJson({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
          }),
        );
      },
    });
    const id = { namespace: ['test'], name: 'expiry' };
    const expired = await catalog.expireSnapshots(id, options);
    assert.deepEqual(
      expired.metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
      [head],
    );
    assert.equal(expired.metadata.refs.short_lived, undefined);
    assert.deepEqual(await readdir(join(table.directory, 'data')), files);
    await catalog.expireSnapshots(id, options);
    assert.equal(posts, 1);
  },
);

test(
  'REST expiry guards schema and spec removal and replans when a concurrent tag protects them',
  async (t) => {
    let table = await create(t);
    table = await table.updateProperties({
      'commit.retry.num-retries': '1',
      'commit.retry.min-wait-ms': '0',
    });
    table = await table.updatePartitionSpec([
      { 'source-id': 1, name: 'old', transform: 'bucket[2]' },
    ]);
    const oldSpec = table.metadata['default-spec-id'];
    table = await table.append([row(1)]);
    const old = table.metadata['current-snapshot-id'];
    const oldSchema = table.metadata['current-schema-id'];
    const [{ file }] = await table.planFiles();
    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema({
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'label', type: 'string', required: false },
      ],
    });
    table = await table.removeFiles([file.path]);
    table = await table.append([{ ...row(2), label: 'current' }]);
    const now = table.metadata['last-updated-ms'] + 1000;
    const options = {
      olderThan: now, now, cleanExpiredMetadata: true, cleanupLevel: 'none',
    };
    const id = { namespace: ['test'], name: 'expiry' };
    const expectedRemovals = [
      { action: 'remove-schemas', 'schema-ids': [oldSchema] },
      { action: 'remove-partition-specs', 'spec-ids': [oldSpec] },
    ];
    const posts = [];
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      metadataLocationGuard: (location) => ({
        type: 'assert-metadata-location',
        location,
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (request.method === 'GET') {
          assert.equal(url.searchParams.get('snapshots'), 'all');
        } else {
          const { updates, requirements } = parseIcebergJson(request.body);
          assert.deepEqual(requirements.at(-1), {
            type: 'assert-metadata-location',
            location: table.metadataLocation,
          });
          posts.push(updates);
          if (posts.length === 1) {
            table = await table.setRef('audit', old, 'tag');
            return new Response(
              JSON.stringify({
                error: {
                  type: 'CommitFailedException',
                  message: 'metadata changed',
                },
              }),
              { status: 409 },
            );
          }
          table = await table.expireSnapshots(options);
        }
        return new Response(
          stringifyIcebergJson({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
          }),
        );
      },
    });
    const unguarded = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url) {
        assert.equal(url.pathname, '/v1/config');
        return new Response('{}');
      },
    });
    await assert.rejects(
      unguarded.expireSnapshots(id, options),
      /requires a metadata location guard/,
    );
    const protectedHistory = await catalog.expireSnapshots(id, options);
    assert.deepEqual(posts[0].slice(-2), expectedRemovals);
    assert.deepEqual(
      posts[1].map((update) => update.action),
      ['remove-snapshots'],
    );
    assert.ok(
      protectedHistory.metadata.schemas.some(
        (item) => item['schema-id'] === oldSchema,
      ),
    );
    assert.ok(
      protectedHistory.metadata['partition-specs'].some(
        (item) => item['spec-id'] === oldSpec,
      ),
    );
    assert.equal(protectedHistory.metadata.refs.audit['snapshot-id'], old);
    table = await table.removeRef('audit');
    const expired = await catalog.expireSnapshots(id, options);
    assert.deepEqual(posts[2].slice(-2), expectedRemovals);
    assert.ok(
      !expired.metadata.schemas.some((item) => item['schema-id'] === oldSchema),
    );
    assert.ok(
      !expired.metadata['partition-specs'].some(
        (item) => item['spec-id'] === oldSpec,
      ),
    );
    assert.deepEqual(await Array.fromAsync(table.scan()), [
      { ...row(2), label: 'current' },
    ]);
  },
);

test(
  'removes only the selected statistics registration and leaves the original object readable',
  async (t) => {
    let table = await create(t);
    table = await table.append([row(1)]);
    const first = table.metadata['current-snapshot-id'];
    const input = {
      type: 'test-statistics',
      fields: [1],
      data: Buffer.from('statistics'),
    };
    table = await table.writeTableStatistics([input]);
    const firstPath = table.metadata.statistics[0]['statistics-path'];
    table = await table.append([row(2)]);
    const second = table.metadata['current-snapshot-id'];
    table = await table.writeTableStatistics([input]);
    assert.equal(await table.removeStatistics(-1n), table);
    table = await table.removeStatistics(first);
    assert.equal(
      await table.readTableStatistics({ snapshotId: first }),
      undefined,
    );
    assert.deepEqual(
      await (await table.readTableStatistics()).readBlob(0),
      input.data,
    );
    assert.equal(
      (await localFileIO.read(firstPath)).subarray(0, 4).toString(),
      'PFA1',
    );

    let posts = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (request.method === 'POST') {
          posts++;
          const { requirements, updates } = parseIcebergJson(request.body);
          assert.deepEqual(requirements, [
            { type: 'assert-table-uuid', uuid: table.metadata['table-uuid'] },
          ]);
          assert.deepEqual(
            updates.map((update) => ({
              ...update,
              'snapshot-id': BigInt(update['snapshot-id']),
            })),
            [{ action: 'remove-statistics', 'snapshot-id': second }],
          );
          table = await table.removeStatistics(second);
        }
        return new Response(
          stringifyIcebergJson({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
          }),
        );
      },
    });
    const id = { namespace: ['test'], name: 'statistics' };
    assert.deepEqual(
      (await catalog.removeStatistics(id, second)).metadata.statistics,
      [],
    );
    assert.equal(await table.readTableStatistics(), undefined);
    await catalog.removeStatistics(id, second);
    assert.equal(posts, 1);
  },
);

test(
  'retries configured local metadata conflicts while preserving expected refs and retention',
  async (t) => {
    let table = await create(t);
    table = await table.updateProperties({
      'commit.retry.num-retries': '1',
      'commit.retry.min-wait-ms': '0',
    });
    const stale = table;
    await table.updateProperties({ owner: 'analytics' });
    table = await stale.updateProperties({ team: 'infra' });
    assert.equal(table.metadata.properties.owner, 'analytics');
    assert.equal(table.metadata.properties.team, 'infra');
    table = await stale.updateSortOrder([
      {
        'source-id': 1,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-last',
      },
    ]);
    assert.equal(table.metadata.properties.team, 'infra');
    assert.equal(table.metadata['default-sort-order-id'], 1);

    table = await table.append([row(1)]);
    const first = table.metadata['current-snapshot-id'];
    table = await table.setRef('review', first);
    const audit = await table.append([row(2)], { branch: 'review' });
    table = await audit.append([row(3)], { branch: 'review' });
    await assert.rejects(
      audit.fastForwardBranch('main', 'review', {
        expectedSnapshotId: audit.metadata.refs.review['snapshot-id'],
      }),
      /has moved/,
    );
    table = await audit.fastForwardBranch('main', 'review');
    assert.deepEqual(await read(table), [row(1), row(2), row(3)]);
    await table.setRef('retained', first, 'tag');
    const now = table.metadata['last-updated-ms'] + 1000;
    const expired = await table.expireSnapshots({ olderThan: now, now });
    assert.equal(expired.metadata.snapshots.length, 2);
    assert.equal(expired.metadata.refs.retained['snapshot-id'], first);
  },
);

test(
  'retries known REST metadata conflicts without replaying a commit with an unknown outcome',
  async (t) => {
    let table = await create(t);
    table = await table.updateProperties({
      'commit.retry.num-retries': '1',
      'commit.retry.min-wait-ms': '0',
      'commit.status-check.num-retries': '0',
    });
    let posts = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (request.method === 'POST') {
          posts++;
          if (posts === 1) {
            table = await table.updateProperties({
              addedDuringConflict: 'kept',
            });
            return new Response(
              JSON.stringify({
                error: {
                  type: 'CommitFailedException',
                  message: 'known conflict',
                },
              }),
              { status: 409 },
            );
          }
          if (posts === 3) {
            return new Response(null, { status: 503 });
          }
          const { updates } = parseIcebergJson(request.body);
          table = await table.updateProperties(updates[0].updates);
        }
        return new Response(
          stringifyIcebergJson({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
          }),
        );
      },
    });
    const id = { namespace: ['test'], name: 'retry' };
    const updated = await catalog.updateProperties(id, { owner: 'analytics' });
    assert.equal(updated.metadata.properties.owner, 'analytics');
    assert.equal(updated.metadata.properties.addedDuringConflict, 'kept');
    await assert.rejects(
      catalog.updateProperties(id, { owner: 'changed' }),
      RestCommitUnknownError,
    );
    assert.equal(posts, 3);
  },
);

test(
  'changes retention on main without moving its head or publishing another history entry',
  async (t) => {
    let table = await create(t, 2);
    table = await table.append([row(1)]);
    const root = table.metadata['current-snapshot-id'];
    table = await table.append([row(2)]);
    const middle = table.metadata['current-snapshot-id'];
    table = await table.append([row(3)]);
    const head = table.metadata['current-snapshot-id'];
    const history = table.metadata['snapshot-log'];
    const retention = { minSnapshotsToKeep: 2, maxSnapshotAgeMs: 1n };
    await assert.rejects(
      table.setRef('main', root, 'branch', retention),
      /Use rollback or fast-forward/,
    );
    await assert.rejects(
      table.setRef('main', head, 'branch', { maxRefAgeMs: 1n }),
      /main branch never expires/,
    );
    table = await table.setRef('main', head, 'branch', retention);
    assert.deepEqual(table.metadata['snapshot-log'], history);
    assert.deepEqual(table.metadata.refs.main, {
      type: 'branch',
      'snapshot-id': head,
      'min-snapshots-to-keep': 2,
      'max-snapshot-age-ms': 1n,
    });
    assert.equal(await table.setRef('main', head, 'branch', retention), table);
    const now = table.metadata['last-updated-ms'] + 100;
    assert.deepEqual(
      planSnapshotExpiration(table.metadata, { now, olderThan: now }),
      { snapshotIds: [root], refNames: [] },
    );
    assert.deepEqual(await read(table, { snapshotId: middle }), [
      row(1),
      row(2),
    ]);
  },
);
