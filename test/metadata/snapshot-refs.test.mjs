import assert from 'node:assert/strict';
import { readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  CommitConflictError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import {
  RestCatalog,
  parseIcebergJson,
  parseMetadata,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { create, read, row } from './snapshot-refs-fixture.mjs';
import { planSnapshotExpiration } from '../../dist/entrypoints/maintenance.js';

test(
  'rejects a cycle in the retained parent links before opening a table',
  async (t) => {
    let table = await create(t);
    table = await table.append([row(1)]);
    table = await table.append([row(2)]);
    const metadata = structuredClone(table.metadata);
    const [first, head] = metadata.snapshots;
    first['parent-snapshot-id'] = head['snapshot-id'];
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    await assert.rejects(
      LocalTable.open(table.directory),
      /Cycle in snapshot ancestry/,
    );
  },
);

test('rejects a v1 self-cycle outside the current ancestry', async (t) => {
  let table = await create(t, 1);
  table = await table.append([row(1)]);
  const firstId = table.metadata['current-snapshot-id'];
  table = await table.append([row(2)]);
  table = await table.rollback(firstId);
  const metadata = structuredClone(table.metadata);
  const detached = metadata.snapshots[1];
  detached['parent-snapshot-id'] = detached['snapshot-id'];
  assert.throws(
    () => parseMetadata(stringifyIcebergJson(metadata)),
    /Cycle in snapshot ancestry/,
  );
});

test(
  'publishes a validated snapshot by fast-forwarding main and records publication time',
  async (t) => {
    let table = await create(t);
    table = await table.append([row(1)]);
    const start = table.metadata['current-snapshot-id'];
    table = await table.setRef('audit', start, 'branch', {
      minSnapshotsToKeep: 3,
      maxRefAgeMs: 10000n,
    });
    table = await table.append([row(2)], { branch: 'audit' });
    const validated = table.metadata.refs.audit['snapshot-id'];
    const staged = await table.setRef('validated', validated, 'tag');
    table = await staged.append([row(3)], { branch: 'audit' });
    await assert.rejects(
      staged.fastForwardBranch('main', 'audit', {
        expectedSnapshotId: validated,
      }),
      CommitConflictError,
    );
    await assert.rejects(
      table.fastForwardBranch('main', 'audit', {
        expectedSnapshotId: validated,
      }),
      /has moved/,
    );
    assert.deepEqual(await read(table), [row(1)]);
    const before = table.metadata;
    const validatedRows = await read(table, {
      ref: 'validated',
      lineage: true,
    });
    const data = await readdir(join(table.directory, 'data'));
    table = await table.fastForwardBranch('main', 'validated', {
      expectedSnapshotId: validated,
    });
    const after = table.metadata;
    const published = after['snapshot-log'].at(-1);
    assert.deepEqual(after.refs.main, {
      type: 'branch',
      'snapshot-id': validated,
    });
    assert.deepEqual(after.refs.audit, before.refs.audit);
    assert.deepEqual(after.snapshots, before.snapshots);
    assert.equal(after['last-sequence-number'], before['last-sequence-number']);
    assert.equal(after['next-row-id'], before['next-row-id']);
    assert.equal(published['timestamp-ms'], after['last-updated-ms']);
    assert.deepEqual(
      await read(table, { asOf: published['timestamp-ms'] - 1 }),
      [row(1)],
    );
    assert.deepEqual(await read(table, { asOf: published['timestamp-ms'] }), [
      row(1),
      row(2),
    ]);
    assert.deepEqual(await read(table, { lineage: true }), validatedRows);
    assert.deepEqual(
      await Array.fromAsync(
        table.scanAppends({ fromSnapshotExclusive: start }),
      ),
      [row(2)],
    );
    assert.deepEqual(await readdir(join(table.directory, 'data')), data);
    assert.equal(await table.fastForwardBranch('main', 'validated'), table);

    const final = await table.rollback(start);
    assert.deepEqual(await read(final), [row(1)]);
    assert.deepEqual(await read(final, { asOf: published['timestamp-ms'] }), [
      row(1),
      row(2),
    ]);
  },
);

test(
  'moves named branches, preserves retention, and rejects split history and tags as destinations',
  async (t) => {
    let table = await create(t, 2);
    table = await table.append([row(1)]);
    const root = table.metadata['current-snapshot-id'];
    table = await table.setRef('audit', root, 'branch', {
      maxSnapshotAgeMs: 7000n,
    });
    table = await table.setRef('older', root, 'tag');
    table = await table.setRef('target', root, 'branch', {
      minSnapshotsToKeep: 4,
    });
    table = await table.append([row(2)], { branch: 'audit' });
    table = await table.append([row(3)]);
    await assert.rejects(
      table.fastForwardBranch('main', 'audit'),
      /not an ancestor/,
    );
    await assert.rejects(
      table.fastForwardBranch('older', 'audit'),
      /Cannot fast-forward tag/,
    );
    await assert.rejects(
      table.fastForwardBranch('target', 'missing'),
      /Unknown snapshot ref/,
    );
    await assert.rejects(
      table.renameBranch('target', 'older'),
      /already exists/,
    );
    await assert.rejects(table.renameBranch('main', 'renamed'), /non-main/);
    await assert.rejects(table.removeRef('main'), /non-main/);
    await assert.rejects(table.removeRef('missing'), /Unknown snapshot ref/);
    const log = table.metadata['snapshot-log'];
    const tip = table.metadata.refs.audit['snapshot-id'];
    table = await table.fastForwardBranch('target', 'audit');
    table = await table.fastForwardBranch('pristine', 'audit');
    assert.deepEqual(table.metadata.refs.pristine, {
      type: 'branch',
      'snapshot-id': tip,
    });
    const renamed = await table.renameBranch('target', 'review');
    assert.equal(renamed.metadata.refs.target, undefined);
    assert.deepEqual(renamed.metadata.refs.review, {
      type: 'branch',
      'snapshot-id': tip,
      'min-snapshots-to-keep': 4,
    });
    table = await renamed.removeRef('older');
    assert.equal(table.metadata.refs.older, undefined);
    assert.deepEqual(table.metadata['snapshot-log'], log);
    assert.deepEqual(await read(table), [row(1), row(3)]);
    assert.deepEqual(await read(table, { ref: 'review' }), [row(1), row(2)]);
  },
);

test(
  'rolls back strictly before a time on main ancestry and can publish a retained sibling',
  async (t) => {
    let table = await create(t);
    table = await table.append([row(1)]);
    const root = table.metadata.snapshots.at(-1);
    table = await table.setRef('review', root['snapshot-id']);
    table = await table.append([row(2)], { branch: 'review' });
    const sibling = table.metadata.snapshots.at(-1);
    table = await table.append([row(3)]);
    const head = table.metadata.snapshots.at(-1);
    table = await table.setRef('main', head['snapshot-id'], 'branch', {
      minSnapshotsToKeep: 2,
    });
    await assert.rejects(
      table.rollbackToTime(root['timestamp-ms']),
      /No ancestor snapshot strictly before/,
    );
    await assert.rejects(
      table.rollback(sibling['snapshot-id']),
      /must be an ancestor/,
    );
    await assert.rejects(table.setCurrentSnapshot(-1n), /Unknown snapshot/);
    assert.equal(await table.rollbackToTime(head['timestamp-ms'] + 1), table);
    table = await table.rollbackToTime(new Date(head['timestamp-ms']));
    assert.deepEqual(await read(table), [row(1)]);
    assert.deepEqual(await read(table, { asOf: head['timestamp-ms'] }), [
      row(1),
      row(3),
    ]);
    const before = table.metadata;
    table = await table.setCurrentSnapshot(sibling['snapshot-id']);
    assert.deepEqual(await read(table), [row(1), row(2)]);
    assert.deepEqual(table.metadata.refs.main, {
      type: 'branch',
      'snapshot-id': sibling['snapshot-id'],
      'min-snapshots-to-keep': 2,
    });
    assert.equal(
      table.metadata['snapshot-log'].at(-1)['snapshot-id'],
      sibling['snapshot-id'],
    );
    assert.equal(
      table.metadata['last-sequence-number'],
      before['last-sequence-number'],
    );
    assert.equal(table.metadata['next-row-id'], before['next-row-id']);
    assert.deepEqual(table.metadata.snapshots, before.snapshots);
    assert.equal(await table.setCurrentSnapshot(sibling['snapshot-id']), table);
  },
);

test(
  'publishes REST snapshot changes under the previous main head requirement',
  async (t) => {
    let table = await create(t);
    table = await table.append([row(1)]);
    const root = table.metadata.snapshots.at(-1);
    table = await table.append([row(2)]);
    const head = table.metadata.snapshots.at(-1);
    const expected = [
      [head['snapshot-id'], root['snapshot-id']],
      [root['snapshot-id'], head['snapshot-id']],
    ];
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (request.method === 'GET') {
          assert.equal(url.searchParams.get('snapshots'), 'all');
        } else {
          assert.equal(request.method, 'POST');
          const [from, to] = expected.shift();
          const { requirements, updates } = parseIcebergJson(request.body);
          const assertHead = requirements.find(
            (requirement) => requirement.type === 'assert-ref-snapshot-id',
          );
          assert.deepEqual(
            { ...assertHead, 'snapshot-id': BigInt(assertHead['snapshot-id']) },
            {
              type: 'assert-ref-snapshot-id',
              ref: 'main',
              'snapshot-id': from,
            },
          );
          assert.deepEqual(
            updates.map((update) => ({
              ...update,
              'snapshot-id': BigInt(update['snapshot-id']),
            })),
            [
              {
                action: 'set-snapshot-ref',
                'ref-name': 'main',
                type: 'branch',
                'snapshot-id': to,
              },
            ],
          );
          table = await table.setCurrentSnapshot(to);
        }
        return new Response(
          stringifyIcebergJson({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
          }),
        );
      },
    });
    const id = { namespace: ['test'], name: 'refs' };
    assert.equal(
      (await catalog.rollbackToTime(id, head['timestamp-ms'])).metadata[
        'current-snapshot-id'
      ],
      root['snapshot-id'],
    );
    assert.equal(
      (await catalog.setCurrentSnapshot(id, head['snapshot-id'])).metadata[
        'current-snapshot-id'
      ],
      head['snapshot-id'],
    );
    assert.equal(expected.length, 0);
  },
);

test('Iceberg v1 keeps legacy refs readable and uses v2 for ref writes', async (
  t,
) => {
  const initial = await create(t, 1);
  let table = await initial.append([row(1)]);
  const first = table.metadata['current-snapshot-id'];
  assert.equal(table.metadata.refs, undefined);
  const unsupported = { icebergCode: 'UNSUPPORTED_FEATURE' };
  await assert.rejects(table.setRef('release', first, 'tag'), unsupported);
  await assert.rejects(table.createRef('audit', first, 'branch'), unsupported);
  await assert.rejects(table.setRef('main', first, 'branch', {
    minSnapshotsToKeep: 2,
  }), unsupported);

  table = await table.append([row(2)]);
  const head = table.metadata['current-snapshot-id'];
  const metadata = structuredClone(table.metadata);
  metadata.refs = {
    main: { type: 'branch', 'snapshot-id': head },
    release: { type: 'tag', 'snapshot-id': first, 'max-ref-age-ms': 1n },
    stale: { type: 'branch', 'snapshot-id': first, 'max-ref-age-ms': 1n },
    audit: { type: 'branch', 'snapshot-id': head },
  };
  await writeFile(
    new URL(table.metadataLocation), stringifyIcebergJson(metadata),
  );
  table = await LocalTable.open(table.directory);
  assert.deepEqual(await read(table, { ref: 'release' }), [row(1)]);
  await assert.rejects(table.renameBranch('audit', 'review'), unsupported);
  await assert.rejects(table.removeRef('release'), unsupported);
  await assert.rejects(
    table.fastForwardBranch('another', 'audit'), unsupported,
  );
  await assert.rejects(
    table.append([row(2)], { branch: 'audit' }), unsupported,
  );
  const cutoff = BigInt(metadata['last-updated-ms']) + 2n;
  const expiration = { now: cutoff, olderThan: cutoff };
  assert.deepEqual(planSnapshotExpiration(table.metadata, expiration), {
    snapshotIds: [first], refNames: ['release', 'stale'],
  });
  table = await table.expireSnapshots(expiration);
  assert.deepEqual(Object.keys(table.metadata.refs).sort(), ['audit', 'main']);
  assert.deepEqual(table.metadata.snapshots.map(
    (snapshot) => snapshot['snapshot-id'],
  ), [head]);
  assert.deepEqual(await read(table, { ref: 'audit' }), [row(1), row(2)]);
  assert.deepEqual(await read(table), [row(1), row(2)]);
  table = await table.upgrade(2);
  const renamed = await table.renameBranch('audit', 'review');
  assert.deepEqual(await read(renamed, { ref: 'review' }), [row(1), row(2)]);
});

test('Iceberg v1 time travel uses the first log entry on a timestamp tie',
  async (t) => {
    let table = await create(t, 1);
    table = await table.append([row(1)]);
    table = await table.append([row(2)]);
    const metadata = structuredClone(table.metadata);
    const [first, second] = metadata['snapshot-log'];
    const timestamp = second['timestamp-ms'];
    first['timestamp-ms'] = timestamp;
    await writeFile(
      new URL(table.metadataLocation), stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(table.directory);
    assert.deepEqual(await read(table, { asOf: timestamp }), [row(1)]);
    assert.deepEqual(await read(table), [row(1), row(2)]);
  });
