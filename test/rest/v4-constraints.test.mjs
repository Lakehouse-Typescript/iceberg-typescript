import assert from 'node:assert/strict';
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  RestCatalog,
  RestCommitUnknownError,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { decodeV4Manifest } from '../../dist/manifests/v4/codec.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const key = {
  type: 'unique',
  name: 'unique_id',
  enforced: true,
  'field-ids': [1],
};
const identifier = (name) => ({ namespace: ['ns'], name });
const requirement = (location, id) => ({
  type: 'test-metadata-pointer',
  base: location,
  table: id.name,
});
const response = (value, status = 200) =>
  new Response(stringifyIcebergJson(value), {
    status,
    headers: { 'content-type': 'application/json' },
  });
const conflict = () =>
  response(
    {
      error: {
        message: 'metadata pointer changed',
        type: 'CommitFailedException',
        code: 409,
      },
    },
    409,
  );
const ids = async (catalog, id) =>
  (await Array.fromAsync(catalog.scan(id)))
    .map((row) => row.id)
    .sort((a, b) => a - b);

async function create(t, constraints, properties = {}) {
  const location = await mkdtemp(join(tmpdir(), 'iceberg-rest-v4-guard-'));
  t.after(() => rm(location, { force: true, recursive: true }));
  const table = await LocalTable.create(location, schema, {
    formatVersion: 4,
    constraints,
    properties: {
      'commit.retry.min-wait-ms': '0',
      'commit.status-check.num-retries': '0',
      ...properties,
    },
  });
  return table.append([{ id: 1 }]);
}

async function contents(table) {
  return (await Array.fromAsync(localFileIO.listFiles(table.metadata.location)))
    .map((file) => file.path)
    .sort();
}

function server(tables) {
  let version = 0;
  const state = new Map(
    Object.entries(tables).map(([name, table]) => [
      name,
      {
        metadata: structuredClone(table.metadata),
        'metadata-location': table.metadataLocation,
      },
    ]),
  );
  const commits = [];
  return {
    state,
    commits,
    beforeCommit: undefined,
    omitConstraintStatuses: false,
    async fetch(input, init) {
      const path = new URL(input).pathname;
      if (path === '/v1/config') {
        return response({ defaults: {}, overrides: {} });
      }
      if (init.method === 'GET') {
        return response(state.get(path.split('/').at(-1)));
      }
      const body = parseIcebergJson(init.body);
      const changes = body['table-changes'] ?? [body];
      commits.push(changes);
      await this.beforeCommit?.(changes);
      for (const { identifier: id, requirements } of changes) {
        const table = state.get(id.name);
        for (const rule of requirements) {
          if (rule.type === 'test-metadata-pointer') {
            assert.equal(rule.table, id.name);
            if (rule.base !== table['metadata-location']) {
              return conflict();
            }
          } else if (rule.type === 'assert-table-uuid') {
            assert.equal(rule.uuid, table.metadata['table-uuid']);
          } else if (rule.type === 'assert-ref-snapshot-id') {
            const expected = table.metadata.refs?.[rule.ref]?.['snapshot-id'];
            assert.equal(
              rule['snapshot-id'] === null ? null : BigInt(rule['snapshot-id']),
              expected == null ? null : BigInt(expected),
            );
          }
          assert.equal(Object.hasOwn(body, 'expectedMetadataLocation'), false);
        }
      }
      for (const { identifier: id, updates } of changes) {
        if (!updates.length) {
          continue;
        }
        const table = state.get(id.name);
        const metadata = structuredClone(table.metadata);
        for (const update of updates) {
          if (update.action === 'add-snapshot') {
            const snapshot = structuredClone(update.snapshot);
            if (this.omitConstraintStatuses) {
              delete snapshot['constraint-statuses'];
            }
            metadata.snapshots.push(snapshot);
            metadata['last-sequence-number'] = snapshot['sequence-number'];
            metadata['last-updated-ms'] = snapshot['timestamp-ms'];
            metadata['next-row-id'] =
              snapshot['first-row-id'] + snapshot['added-rows'];
          } else if (update.action === 'set-snapshot-ref') {
            assert.equal(update['ref-name'], 'main');
            metadata['current-snapshot-id'] = update['snapshot-id'];
            metadata.refs.main = {
              type: 'branch',
              'snapshot-id': update['snapshot-id'],
            };
          } else if (update.action === 'test-set-constraints') {
            metadata.constraints = update.constraints;
            metadata['last-constraint-id'] = update['last-constraint-id'];
          } else {
            assert.fail('Unexpected update ' + update.action);
          }
        }
        table.metadata = metadata;
        table['metadata-location'] =
          metadata.location + '/metadata/remote-' + ++version + '.json';
      }
      return body['table-changes']
        ? new Response(null, { status: 204 })
        : response(state.get(body.identifier.name));
    },
  };
}

const connect = (catalog, guarded = true, extensions = {}) =>
  RestCatalog.connect('http://iceberg.test', {
    allowLocalFileIO: true,
    fetch: catalog.fetch.bind(catalog),
    ...(guarded && { metadataLocationGuard: requirement }),
    ...extensions,
  });

const encodeConstraintUpdates = ({ constraints, lastConstraintId }) => [{
  action: 'test-set-constraints',
  constraints,
  'last-constraint-id': lastConstraintId,
}];

function replaceUuidAfterConflict(mock) {
  mock.beforeCommit = () => {
    const current = mock.state.get('a');
    current['metadata-location'] =
      current.metadata.location + '/metadata/concurrent.json';
    mock.beforeCommit = undefined;
  };
  const fetch = mock.fetch.bind(mock);
  let replaced = false;
  mock.fetch = async (input, init) => {
    if (!replaced && init.method === 'GET' && mock.commits.length) {
      mock.state.get('a').metadata['table-uuid'] = randomUUID();
      replaced = true;
    }
    return fetch(input, init);
  };
}

test('guarded REST v3 publication rejects stale native ORC policy', async (
  t) => {
  const location = await mkdtemp(join(tmpdir(), 'iceberg-rest-orc-policy-'));
  t.after(() => rm(location, { force: true, recursive: true }));
  const property = 'write.orc.column-encryption';
  const configured = (version) =>
    JSON.stringify({
      provider: 0,
      keys: [{ fieldId: 1, name: 'id', algorithm: 'aes-128-ctr', version }],
    });
  const table = await LocalTable.create(location, schema, {
    formatVersion: 3,
    properties: { [property]: configured(1), 'commit.retry.min-wait-ms': '0' },
  });
  const before = await contents(table);
  const mock = server({ protected: table });
  const id = identifier('protected');
  mock.beforeCommit = () => {
    const current = mock.state.get(id.name);
    current.metadata.properties[property] = configured(2);
    current['metadata-location'] =
      current.metadata.location + '/metadata/new-policy.json';
  };
  const catalog = await connect(mock);
  await assert.rejects(
    catalog.append(id, [{ id: 2 }], {
      orcEncryption: {
        generateKey: () => ({
          key: randomBytes(16),
          encryptedKey: randomBytes(32),
        }),
      },
    }),
    /ORC table encryption policy changed during append/,
  );
  assert.deepEqual(
    mock.commits[0][0].requirements.at(-1),
    requirement(table.metadataLocation, id),
  );
  assert.deepEqual(await contents(table), before);
});

test(
  'commits REST constraint edits through the configured catalog extension and checks the receipt',
  async (t) => {
    const table = await create(t);
    const mock = server({ a: table });
    const id = identifier('a');
    const add = [{ action: 'add', constraint: key }];
    await assert.rejects(
      (await connect(mock)).updateConstraints(id, add),
      /requires? a constraint update adapter/,
    );
    const catalog = await connect(mock, true, {
      constraintUpdates({ previous, constraints, lastConstraintId }) {
        assert.equal(previous.length, constraints.length === 1 ? 0 : 1);
        return [
          {
            action: 'test-set-constraints',
            constraints,
            'last-constraint-id': lastConstraintId,
          },
        ];
      },
    });
    const result = await catalog.updateConstraints(id, add);
    assert.deepEqual(
      mock.commits[0][0].requirements.at(-1),
      requirement(table.metadataLocation, id),
    );
    assert.equal(result.metadata.constraints[0]['constraint-id'], 1);
    assert.equal(result.metadata['last-constraint-id'], 1);
    assert.equal(
      result.metadata['current-snapshot-id'],
      table.metadata['current-snapshot-id'],
    );
    const removed = await catalog.updateConstraints(id, [
      { action: 'remove', name: key.name },
    ]);
    assert.deepEqual(removed.metadata.constraints, []);
    assert.equal(removed.metadata['last-constraint-id'], 1);
    const beforeNoop = mock.commits.length;
    const unchanged = await catalog.updateConstraints(id, []);
    assert.equal(mock.commits.length, beforeNoop);
    assert.equal(unchanged.metadata['last-constraint-id'], 1);
  },
);

test('REST constraint edits reject missing UUIDs and invalid adapter output',
  async (t) => {
    const location = await mkdtemp(
      join(tmpdir(), 'iceberg-rest-v1-without-uuid-'),
    );
    t.after(() => rm(location, { force: true, recursive: true }));
    const uuidless = await LocalTable.create(location, schema, {
      formatVersion: 1,
    });
    const missingUuid = server({ a: uuidless });
    missingUuid.state.get('a').metadata['table-uuid'] = undefined;
    const id = identifier('a');
    const constraintUpdates = () => encodeConstraintUpdates({
      constraints: [key],
      lastConstraintId: 1,
    });
    await assert.rejects(
      connect(missingUuid, true, { constraintUpdates })
        .then((catalog) => catalog.updateConstraints(id, [
          { action: 'add', constraint: key },
        ])),
      { icebergCode: 'INVALID_METADATA' },
    );

    const locationless = await create(t);
    const missingLocation = server({ a: locationless });
    const locationCatalog = await connect(missingLocation, true, {
      constraintUpdates,
    });
    const loadTableMetadata = locationCatalog.loadTableMetadata.bind(
      locationCatalog,
    );
    locationCatalog.loadTableMetadata = async (...args) => ({
      ...await loadTableMetadata(...args),
      metadataLocation: undefined,
    });
    await assert.rejects(
      locationCatalog.updateConstraints(id, [
        { action: 'add', constraint: key },
      ]),
      { icebergCode: 'INVALID_RESPONSE' },
    );

    const table = await create(t);
    const mock = server({ a: table });
    const badAction = connect(mock, true, {
      constraintUpdates: () => [{ action: '  ' }],
    });
    await assert.rejects(
      badAction.then((catalog) => catalog.updateConstraints(id, [
        { action: 'add', constraint: key },
      ])),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    const emptyActions = connect(mock, true, { constraintUpdates: () => [] });
    await assert.rejects(
      emptyActions.then((catalog) => catalog.updateConstraints(id, [
        { action: 'add', constraint: key },
      ])),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    assert.equal(mock.commits.length, 0);
  },
);

test(
  'REST constraint edits reject a replacement table after a retry',
  async (t) => {
    const table = await create(t, undefined, {
      'commit.retry.num-retries': '1',
    });
    const mock = server({ a: table });
    const id = identifier('a');
    replaceUuidAfterConflict(mock);
    const catalog = await connect(mock, true, {
      constraintUpdates: encodeConstraintUpdates,
    });
    await assert.rejects(
      catalog.updateConstraints(id, [{ action: 'add', constraint: key }]),
      { icebergCode: 'COMMIT_BASE_REPLACED' },
    );
    assert.equal(mock.commits.length, 1);
  },
);

test(
  'REST maintenance no-work paths preserve the current snapshot',
  async (t) => {
    const location = await mkdtemp(
      join(tmpdir(), 'iceberg-rest-maintenance-no-work-'),
    );
    t.after(() => rm(location, { force: true, recursive: true }));
    const table = await LocalTable.create(location, schema, {
      formatVersion: 4,
      properties: { 'commit.retry.min-wait-ms': '0' },
    });
    const mock = server({ a: table });
    const id = identifier('a');
    const catalog = await connect(mock);
    const head = table.metadata['current-snapshot-id'];

    const validation = await catalog.validateConstraints(id);
    assert.equal(validation.metadata['current-snapshot-id'], head);
    assert.equal(mock.commits.length, 0);
    await catalog.planCompaction(id, {
      signal: new AbortController().signal,
    });
    assert.equal(mock.commits.length, 0);
    await catalog.compact(id, { partialProgress: { maxCommits: 1 } });
    assert.equal(mock.commits.length, 0);
    await catalog.compact(id);
    assert.equal(mock.commits.length, 0);
    await catalog.convertEqualityDeletes(id, { paths: [] });
    assert.equal(mock.commits.length, 0);
    const preview = await catalog.repairFileMetrics(id);
    assert.ok(preview.table);
    const repaired = await catalog.repairFileMetrics(id, { dryRun: false });
    assert.ok(repaired.table);
    assert.equal(mock.commits.length, 0);
    await catalog.rewriteManifests(id, {
      signal: new AbortController().signal,
    });
    await catalog.rewriteManifests(id);

    assert.equal(mock.commits.length, 0);
    assert.equal((await catalog.loadTableMetadata(id)).metadata[
      'current-snapshot-id'
    ], head);
  },
);

test(
  'REST validation and manifest rewrite reject replaced tables on retry',
  async (t) => {
    const constraint = {
      type: 'check',
      name: 'all_twos',
      enforced: false,
      expression: {
        type: 'eq',
        left: { type: 'reference', id: 1 },
        right: 1,
      },
    };
    const validatingTable = await create(t, [constraint], {
      'commit.retry.num-retries': '1',
    });
    const validationMock = server({ a: validatingTable });
    replaceUuidAfterConflict(validationMock);
    const id = identifier('a');
    const validatingCatalog = await connect(validationMock);
    await assert.rejects(
      validatingCatalog.validateConstraints(id, { retries: 1 }),
      { icebergCode: 'COMMIT_BASE_REPLACED' },
    );
    assert.equal(validationMock.commits.length, 1);

    const rewritingTable = await create(t, undefined, {
      'commit.retry.num-retries': '1',
    });
    const rewriteMock = server({ a: rewritingTable });
    replaceUuidAfterConflict(rewriteMock);
    const rewritingCatalog = await connect(rewriteMock);
    await assert.rejects(
      rewritingCatalog.rewriteManifests(id, { targetSizeBytes: 1 }),
      { icebergCode: 'COMMIT_BASE_REPLACED' },
    );
    assert.equal(rewriteMock.commits.length, 1);
  },
);

test('REST publishes a prepared manifest rewrite', async (t) => {
  const table = await create(t);
  const mock = server({ a: table });
  const id = identifier('a');
  const catalog = await connect(mock);
  await catalog.rewriteManifests(id, { skipIfOptimal: true });
  await catalog.transaction(id, (tx) =>
    tx.rewriteManifests({ skipIfOptimal: true })
  );
  assert.equal(mock.commits.length, 0);
  const rewritten = await catalog.rewriteManifests(id, {
    skipIfOptimal: true, targetSizeBytes: 1,
  });
  assert.equal(mock.commits.length, 1);
  assert.notEqual(
    rewritten.metadata['current-snapshot-id'],
    table.metadata['current-snapshot-id'],
  );
});

test(
  'REST validates existing rows under a metadata pointer guard without replacing data files',
  async (t) => {
    const table = await create(t, [
      {
        type: 'check',
        name: 'all_twos',
        enforced: false,
        expression: {
          type: 'eq',
          left: { type: 'reference', id: 1 },
          right: 2,
        },
      },
    ]);
    const mock = server({ a: table });
    const id = identifier('a');
    await assert.rejects(
      (await connect(mock, false)).validateConstraints(id),
      /requires a metadata location guard/,
    );
    const catalog = await connect(mock);
    const { metadata } = await catalog.validateConstraints(id);
    const snapshot = metadata.snapshots.at(-1);
    assert.deepEqual(
      mock.commits[0][0].requirements.at(-1),
      requirement(table.metadataLocation, id),
    );
    assert.equal(snapshot.summary.operation, 'replace');
    assert.equal(
      snapshot['parent-snapshot-id'],
      table.metadata['current-snapshot-id'],
    );
    assert.deepEqual(snapshot['constraint-statuses'], { invalid: [1] });
    assert.deepEqual(await ids(catalog, id), [1]);
    const selected = await catalog.validateConstraints(id, {
      names: ['all_twos'],
      retries: 1,
    });
    assert.deepEqual(
      selected.metadata.snapshots.at(-1)['constraint-statuses'],
      { invalid: [1] },
    );
  },
);

test(
  'guards and validates REST v4 writes before sending snapshot updates',
  async (t) => {
    const table = await create(t, [key]);
    const mock = server({ a: table });
    const id = identifier('a');
    await assert.rejects(
      (await connect(mock, false)).append(id, [{ id: 2 }]),
      /enforced constraints/,
    );
    assert.equal(mock.commits.length, 0);
    const catalog = await connect(mock);
    const { metadata } = await catalog.append(id, [{ id: 2 }]);
    assert.deepEqual(
      mock.commits[0][0].requirements.at(-1),
      requirement(table.metadataLocation, id),
    );
    assert.deepEqual(metadata.snapshots.at(-1)['constraint-statuses'], {
      validated: [1],
    });
    assert.deepEqual(await ids(catalog, id), [1, 2]);
    const before = await contents(table);
    await assert.rejects(
      catalog.append(id, [{ id: 2 }]),
      /Constraint unique_id would be violated/,
    );
    assert.equal(mock.commits.length, 1);
    assert.deepEqual(await contents(table), before);
  },
);

test(
  'finalizes inherited v4 deletes in one guarded REST metadata commit',
  async (t) => {
    const location = await mkdtemp(join(tmpdir(), 'iceberg-rest-v4-finalize-'));
    t.after(() => rm(location, { force: true, recursive: true }));
    let table = await LocalTable.create(location, schema, {
      formatVersion: 3,
      properties: {
        'commit.manifest-merge.enabled': 'false',
        'commit.retry.min-wait-ms': '0',
      },
    });
    table = await table.append([{ id: 1 }, { id: 2 }, { id: 3 }]);
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions([{ path: file.path, position: 0n }]);
    table = await table.deleteEqual(['id'], [{ id: 2 }]);
    const historical = table.metadata['current-snapshot-id'];
    table = await table.upgrade(4);
    const [{ file: originalFile }] = await table.planFiles();

    const mock = server({ a: table });
    const id = identifier('a');
    const catalog = await connect(mock);
    const concurrentLocation = table.metadata.location +
      '/metadata/concurrent.json';
    mock.beforeCommit = () => {
      const current = mock.state.get('a');
      current.metadata.properties['test.concurrent'] = 'true';
      current['metadata-location'] = concurrentLocation;
      mock.beforeCommit = undefined;
    };
    const finalized = await catalog.finalizeV4Upgrade(id, { retries: 1 });

    assert.equal(mock.commits.length, 2);
    assert.deepEqual(
      mock.commits[1][0].requirements.at(-1),
      requirement(concurrentLocation, id),
    );
    assert.ok(
      mock.commits[1][0].updates.filter(
        (update) => update.action === 'add-snapshot',
      ).length > 1,
    );
    assert.deepEqual(await ids(catalog, id), [3]);
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(id, { snapshotId: historical })),
      [{ id: 3 }],
    );
    const current = finalized.metadata.snapshots.find(
      (snapshot) =>
        snapshot['snapshot-id'] === finalized.metadata['current-snapshot-id'],
    );
    const root = await decodeV4Manifest(
      await localFileIO.read(current['root-manifest']),
    );
    assert.ok(root.files.every((entry) =>
      entry.manifestInfo?.formatVersion !== 0
    ));
    const tasks = await (await catalog.openTable(id)).planFiles();
    assert.ok(tasks.some((task) => task.file.path === originalFile.path));

    await catalog.finalizeV4Upgrade(id);
    assert.equal(mock.commits.length, 2);
  },
);

test('REST v4 finalization requires a metadata location guard', async (t) => {
  const table = await create(t);
  const mock = server({ a: table });
  const id = identifier('a');
  const unguarded = await connect(mock, false);

  await assert.rejects(
    unguarded.finalizeV4Upgrade(id),
    /requires a metadata location guard/,
  );
  await assert.rejects(
    unguarded.transaction(id, (transaction) =>
      transaction.finalizeV4Upgrade(),
    ),
    /requires a metadata location guard/,
  );
  assert.equal(mock.commits.length, 0);
});

test(
  'same-head REST v4 metadata changes reject stale staging even before constraints existed',
  async (t) => {
    const table = await create(t);
    const mock = server({ a: table });
    const id = identifier('a');
    const head = table.metadata['current-snapshot-id'];
    const catalog = await connect(mock);
    const before = await contents(table);
    mock.beforeCommit = () => {
      const live = mock.state.get('a');
      live.metadata.constraints = [
        { ...key, 'constraint-id': 1, 'timestamp-ms': Date.now() },
      ];
      live.metadata['last-constraint-id'] = 1;
      live['metadata-location'] =
        live.metadata.location + '/metadata/concurrent.json';
      assert.equal(live.metadata['current-snapshot-id'], head);
      mock.beforeCommit = undefined;
    };
    await assert.rejects(
      catalog.append(id, [{ id: 1 }], { retries: 1 }),
      /Constraint unique_id would be violated/,
    );
    assert.equal(mock.commits.length, 1);
    assert.deepEqual(
      mock.commits[0][0].requirements.at(-1),
      requirement(table.metadataLocation, id),
    );
    assert.equal(mock.state.get('a').metadata['current-snapshot-id'], head);
    assert.deepEqual(await ids(catalog, id), [1]);
    assert.deepEqual(await contents(table), before);
  },
);

test(
  'guards each v4 multi-table participant and cleans all drafts on a known conflict',
  async (t) => {
    const [a, b] = await Promise.all([create(t, [key]), create(t)]);
    const mock = server({ a, b });
    const [left, right] = [identifier('a'), identifier('b')];
    const catalog = await connect(mock);
    const result = await catalog.transaction([left, right], async (tx) => {
      await tx.table(left).append([{ id: 2 }]);
      await tx.table(left).append([{ id: 3 }]);
      await tx.table(right).append([{ id: 4 }]);
    });
    const [one, two] = mock.commits[0];
    assert.deepEqual(
      one.requirements.at(-1),
      requirement(a.metadataLocation, left),
    );
    assert.deepEqual(
      two.requirements.at(-1),
      requirement(b.metadataLocation, right),
    );
    assert.deepEqual(
      result[0].metadata.snapshots
        .slice(-2)
        .map((snapshot) => snapshot['constraint-statuses']),
      [{ validated: [1] }, { validated: [1] }],
    );
    const before = await Promise.all([contents(a), contents(b)]);
    mock.beforeCommit = () => {
      mock.state.get('b')['metadata-location'] =
        b.metadata.location + '/metadata/changed.json';
    };
    await assert.rejects(
      catalog.transaction([left, right], async (tx) => {
        await tx.table(left).append([{ id: 8 }]);
      }, { retries: 0 }),
      /metadata pointer changed/,
    );
    assert.deepEqual(await ids(catalog, left), [1, 2, 3]);
    assert.deepEqual(await ids(catalog, right), [1, 4]);
    assert.deepEqual(await Promise.all([contents(a), contents(b)]), before);
  },
);

test(
  'verifies guarded constraint statuses in single-transaction commit receipts',
  async (t) => {
    const table = await create(t, [key]);
    const mock = server({ a: table });
    const id = identifier('a');
    const catalog = await connect(mock);
    const result = await catalog.transaction(id, (tx) =>
      tx.append([{ id: 2 }]),
    );
    assert.deepEqual(result.metadata.snapshots.at(-1)['constraint-statuses'], {
      validated: [1],
    });
    assert.deepEqual(
      mock.commits[0][0].requirements.at(-1),
      requirement(table.metadataLocation, id),
    );

    mock.omitConstraintStatuses = true;
    await assert.rejects(
      catalog.transaction(id, (tx) => tx.append([{ id: 3 }])),
      RestCommitUnknownError,
    );
    const [update] = mock.commits[1][0].updates;
    assert.deepEqual(update.snapshot['constraint-statuses'], {
      validated: [1],
    });
    assert.deepEqual(await ids(catalog, id), [1, 2, 3]);
  },
);
