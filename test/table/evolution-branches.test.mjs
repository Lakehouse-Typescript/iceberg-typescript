import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { test } from 'node:test';
import {
  CommitConflictError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { nextMetadataId } from '../../dist/metadata/schema/values.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-evolution-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

async function create(root, name, formatVersion, properties) {
  return LocalTable.create(join(root, name), schema, {
    formatVersion,
    ...(properties && { properties }),
  });
}

async function omitMetadata(table, keys) {
  const metadata = structuredClone(table.metadata);
  for (const key of keys) {
    delete metadata[key];
  }
  await writeFile(
    fileURLToPath(table.metadataLocation),
    stringifyIcebergJson(metadata),
  );
  return LocalTable.open(table.directory);
}

test('updates properties on legacy metadata and keeps encryption keys fixed',
  async (t) => {
    const root = await workspace(t);
    const table = await omitMetadata(
      await create(root, 'legacy-v4', 4),
      ['properties', 'snapshots'],
    );
    await assert.rejects(
      table.updateProperties({ 'format-version': '3' }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      table.updateProperties({ invalid: 1 }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    const changed = await table.updateProperties({
      'write.v4.manifest-layout': 'draft',
    });
    assert.equal(
      changed.metadata.properties['write.v4.manifest-layout'],
      'draft',
    );
    const removed = await changed.updateProperties({}, [
      'write.v4.manifest-layout',
    ]);
    assert.deepEqual(removed.metadata.properties, {});

    const encrypted = await create(root, 'encrypted', 4, {
      'encryption.key-id': 'key-a',
    });
    await assert.rejects(
      encrypted.updateProperties({ 'encryption.key-id': 'key-b' }),
      { icebergCode: 'INVALID_OPERATION' },
    );
  },
);

test('evolves legacy schemas and reuses stored sort orders', async (t) => {
  const root = await workspace(t);
  const legacy = await omitMetadata(
    await create(root, 'legacy-schema', 1),
    ['schemas'],
  );
  const evolved = await legacy.updateSchema({
    ...schema,
    fields: [
      ...schema.fields,
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  });
  assert.equal(evolved.metadata.schemas.length, 2);
  assert.equal(evolved.metadata.schema.fields.at(-1).name, 'label');
  assert.strictEqual(
    await evolved.updateSchema(evolved.metadata.schema),
    evolved,
  );
  assert.strictEqual(await evolved.updateSchema(() => undefined), evolved);

  const renamed = await (await create(root, 'rename-schema', 1)).updateSchema({
    ...schema,
    fields: [{ ...schema.fields[0], name: 'identifier' }],
  });
  const restored = await renamed.updateSchema(schema);
  assert.equal(restored.metadata['current-schema-id'], 0);

  const unsorted = await omitMetadata(
    await create(root, 'legacy-sort', 1),
    ['sort-orders'],
  );
  assert.strictEqual(await unsorted.updateSortOrder([]), unsorted);
  const emptyPrior = await create(root, 'empty-sort', 1);
  const emptyMetadata = structuredClone(emptyPrior.metadata);
  emptyMetadata['sort-orders'] = [];
  await writeFile(
    fileURLToPath(emptyPrior.metadataLocation),
    stringifyIcebergJson(emptyMetadata),
  );
  const noOrders = await LocalTable.open(emptyPrior.directory);
  const defaultOrder = await noOrders.updateSortOrder([]);
  assert.deepEqual(defaultOrder.metadata['sort-orders'], [
    { 'order-id': 0, fields: [] },
  ]);
  const sort = (direction) => [{
    'source-id': 1,
    transform: 'identity',
    direction,
    'null-order': direction === 'asc' ? 'nulls-first' : 'nulls-last',
  }];
  const first = await unsorted.updateSortOrder(sort('asc'));
  const second = await first.updateSortOrder(sort('desc'));
  const prior = await second.updateSortOrder(sort('asc'));
  assert.equal(prior.metadata['default-sort-order-id'], 1);
  assert.equal(prior.metadata['sort-orders'].length, 3);
  assert.strictEqual(await prior.updateSortOrder(sort('asc')), prior);

  const resolvedSort = await create(root, 'resolved-sort', 3);
  await resolvedSort.updateSortOrder(sort('asc'), {
    transformResolver: () => undefined,
  });

  const upgraded = await (await create(root, 'upgrade-v1', 1)).upgrade(3);
  assert.equal(upgraded.metadata['format-version'], 3);
});

test('handles no-op validation, statistics, location, and partition updates',
  async (t) => {
    const root = await workspace(t);
    const v4 = await create(root, 'constraints', 4);
    assert.strictEqual(await v4.addStatsFields([]), v4);
  assert.strictEqual(await v4.validateConstraints(), v4);
  assert.strictEqual(
    await v4.validateConstraints({ retries: 0, names: [] }),
    v4,
  );

    const table = await create(root, 'locations', 3);
    await assert.rejects(table.updateLocation('  '), {
      icebergCode: 'INVALID_ARGUMENT',
    });
    const abortedLocation = new AbortController();
    abortedLocation.abort();
    await assert.rejects(
      table.updateLocation(join(root, 'aborted'), {
        signal: abortedLocation.signal,
      }),
      { name: 'AbortError' },
    );
    assert.strictEqual(
      await table.updateLocation(table.metadata.location),
      table,
    );

    const abortedPartition = new AbortController();
    abortedPartition.abort();
    await assert.rejects(
      table.updatePartitionSpec([], { signal: abortedPartition.signal }),
      { name: 'AbortError' },
    );

    const controller = new AbortController();
    const throwIfAborted = controller.signal.throwIfAborted.bind(
      controller.signal,
    );
    let checks = 0;
    Object.defineProperty(controller.signal, 'throwIfAborted', {
      value() {
        checks++;
        if (checks === 3) {
          controller.abort();
        }
        throwIfAborted();
      },
    });
    await assert.rejects(
      table.updatePartitionSpec([], { signal: controller.signal }),
      { name: 'AbortError' },
    );
    assert.equal(checks, 3);

    await table.transaction(async ({ table: draft }) => {
      await draft.updatePartitionSpec([]);
    });
    await table.transaction(async ({ table: draft }) => {
      await draft.updateProperties({ marker: 'staged' });
      await assert.rejects(
        draft.updatePartitionSpec([]),
        CommitConflictError,
      );
    });

    const schemaAbort = new AbortController();
    schemaAbort.abort();
    await assert.rejects(
      table.updateSchema(schema, { signal: schemaAbort.signal }),
      { name: 'AbortError' },
    );
    const proposalAbort = new AbortController();
    await assert.rejects(
      table.updateSchema((edit) => {
        proposalAbort.abort();
        return edit.addColumn('label', 'string');
      }, { signal: proposalAbort.signal }),
      { name: 'AbortError' },
    );
  },
);

test('cleans failed v4 relocations and tracks staged manifest dependencies',
  async (t) => {
    const root = await workspace(t);
    const initial = await create(root, 'stale-v4', 4);
    const populated = await initial.append([{ id: 1 }]);
    const stale = await LocalTable.open(populated.directory);
    await populated.updateProperties({ marker: 'current' });
    await assert.rejects(
      stale.updateLocation(join(root, 'stale-target')),
      CommitConflictError,
    );

    const stagedBase = await create(root, 'staged-v4', 4);
    const staged = await stagedBase.append([{ id: 2 }]);
    const target = join(root, 'staged-target');
    const relocated = await staged.transaction(async ({ table }) => {
      await table.updateLocation(target);
    });
    assert.equal(relocated.metadata.location, pathToFileURL(target).href);
  },
);

test('allocates IDs across long and unordered metadata histories', () => {
  for (const key of ['schema-id', 'spec-id', 'order-id']) {
    const history = Array.from({ length: 150_000 }, (_, i) => ({ [key]: i }));
    history[1][key] = 170_000;
    assert.equal(nextMetadataId(history, key), 170_001);
    history[1][key] = 2 ** 31 - 1;
    assert.throws(() => nextMetadataId(history, key), {
      icebergCode: 'INVALID_METADATA',
    });
  }
});
