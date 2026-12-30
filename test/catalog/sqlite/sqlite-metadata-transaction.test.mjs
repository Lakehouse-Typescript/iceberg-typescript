import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const namespace = ['transactions'];
const id = { namespace, name: 'existing' };

async function setup(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-metadata-transaction-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(() => catalog.close());
  catalog.createNamespace(namespace);
  return catalog;
}

test('SQLite metadata transactions commit new and updated tables', async (t) => {
  const catalog = await setup(t);
  const original = await catalog.createTable(id, schema);
  const changedMetadata = structuredClone(original.metadata);
  changedMetadata.properties = {
    ...changedMetadata.properties,
    owner: 'catalog-test',
  };

  await catalog.commitTableMetadataTransaction([{
    identifier: id,
    expectedMetadataLocation: original.metadataLocation,
    metadata: changedMetadata,
  }]);
  const changed = await catalog.loadTable(id);
  assert.equal(changed.metadataVersion, 1);
  assert.equal(changed.metadata.properties.owner, 'catalog-test');
  assert.deepEqual(
    changed.metadata['metadata-log'].map((entry) => entry['metadata-file']),
    [original.metadataLocation],
  );
  assert.ok(
    changed.metadata['last-updated-ms'] >=
      original.metadata['last-updated-ms'],
  );

  const createdId = { namespace, name: 'created-by-transaction' };
  const createdMetadata = await catalog.prepareTableMetadata(
    createdId,
    schema,
    {
      stageCreate: true,
      properties: { purpose: 'metadata-transaction' },
    },
  );
  catalog.reserveTableLocation(createdId, createdMetadata);
  await catalog.commitTableMetadataTransaction([{
    identifier: createdId,
    metadata: createdMetadata,
  }]);
  const created = await catalog.loadTable(createdId);
  assert.equal(created.metadataVersion, 0);
  assert.equal(created.metadata.properties.purpose, 'metadata-transaction');
  assert.equal(created.metadata['metadata-log'].length, 0);
});

test('SQLite metadata transactions reject duplicate and stale bases', async (t) => {
  const catalog = await setup(t);
  const original = await catalog.createTable(id, schema);
  await assert.rejects(
    catalog.commitTableMetadataTransaction([
      {
        identifier: id,
        expectedMetadataLocation: original.metadataLocation,
        metadata: original.metadata,
      },
      {
        identifier: { ...id },
        expectedMetadataLocation: original.metadataLocation,
        metadata: original.metadata,
      },
    ]),
    /cannot be declared twice/i,
  );

  const changed = await original.updateProperties({ concurrent: 'yes' });
  await assert.rejects(
    catalog.commitTableMetadataTransaction([{
      identifier: id,
      expectedMetadataLocation: original.metadataLocation,
      metadata: original.metadata,
    }]),
    /metadata changed before the transaction commit/i,
  );

  const replacedUuid = structuredClone(changed.metadata);
  replacedUuid['table-uuid'] = '00000000-0000-4000-8000-000000000000';
  await assert.rejects(
    catalog.commitTableMetadataTransaction([{
      identifier: id,
      expectedMetadataLocation: changed.metadataLocation,
      metadata: replacedUuid,
    }]),
    /table UUID changed/i,
  );
  assert.equal(
    (await catalog.loadTable(id)).metadataLocation,
    changed.metadataLocation,
  );
});

test('SQLite metadata transactions check tables without changing metadata', async (
  t,
) => {
  const catalog = await setup(t);
  const original = await catalog.createTable(id, schema);

  await catalog.commitTableMetadataTransaction([{
    identifier: id,
    expectedMetadataLocation: original.metadataLocation,
  }]);
  assert.equal((await catalog.loadTable(id)).metadataLocation,
    original.metadataLocation);

  const changed = await original.updateProperties({ concurrent: 'yes' });
  await assert.rejects(
    catalog.commitTableMetadataTransaction([{
      identifier: id,
      expectedMetadataLocation: original.metadataLocation,
    }]),
    /metadata changed during the SQLite transaction/i,
  );
  assert.equal((await catalog.loadTable(id)).metadataLocation,
    changed.metadataLocation);
});

test('SQLite metadata transactions reject invalid declarations and aborts', async (t) => {
  const catalog = await setup(t);
  await assert.rejects(catalog.commitTableMetadataTransaction([]), {
    icebergCode: 'INVALID_ARGUMENT',
  });

  const missingId = { namespace, name: 'missing' };
  const missingMetadata = await catalog.prepareTableMetadata(missingId, schema);
  await assert.rejects(
    catalog.commitTableMetadataTransaction([{
      identifier: missingId,
      expectedMetadataLocation: 'file:///missing/metadata.json',
      metadata: missingMetadata,
    }]),
    /No such SQLite catalog table/i,
  );

  const existingId = { namespace, name: 'already-exists' };
  await catalog.createTable(existingId, schema);
  const existingMetadata = await catalog.prepareTableMetadata(
    existingId,
    schema,
  );
  await assert.rejects(
    catalog.commitTableMetadataTransaction([{
      identifier: existingId,
      metadata: existingMetadata,
    }]),
    /Table already exists/i,
  );

  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    catalog.commitTableMetadataTransaction([], { signal: controller.signal }),
    (error) => error?.name === 'AbortError',
  );
});
