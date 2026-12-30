import assert from 'node:assert/strict';
import { access, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { stringifyIcebergJson } from '../../../dist/index.js';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';
import { storageLocationPrefixEntries } from
  '../../../dist/io/locations/storage-location.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-location-security-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(() => catalog.close());
  await catalog.createNamespace(['events']);
  return { root, warehouse: join(root, 'warehouse'), catalog };
}

test('indexes canonical prefixes for local table locations', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-local-prefixes-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const location = join(root, 'warehouse', 'events', 'table');
  const prefixes = storageLocationPrefixEntries(location);

  assert.ok(prefixes);
  assert.ok(
    prefixes.some(({ key }) => key === 'local:' + join(root, 'warehouse')),
  );
  assert.deepEqual(prefixes.filter(({ isRoot }) => isRoot), [{
    key: 'local:' + location,
    isRoot: true,
  }]);
});

test('table creation and location changes stay inside non-overlapping roots',
  async (t) => {
    const { root, warehouse, catalog } = await workspace(t);
    const firstId = { namespace: ['events'], name: 'first' };
    const secondId = { namespace: ['events'], name: 'second' };
    const first = await catalog.createTable(firstId, schema);
    const second = await catalog.createTable(secondId, schema);
    await assert.rejects(
      catalog.createTable(
        { namespace: ['events'], name: 'shared-data' },
        schema,
        { properties: { 'write.data.path': second.metadata.location } },
      ),
      { icebergCode: 'INVALID_METADATA' },
    );
    await assert.rejects(
      catalog.createTable(
        { namespace: ['events'], name: 'shared-metadata' },
        schema,
        { properties: { 'write.metadata.path': second.metadata.location } },
      ),
      { icebergCode: 'INVALID_METADATA' },
    );

    await assert.rejects(
      catalog.createTable(
        { namespace: ['events'], name: 'outside' },
        schema,
        { location: join(root, 'outside') },
      ),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    const outsideLocation = structuredClone(first.metadata);
    outsideLocation.location = join(root, 'outside-location');
    await assert.rejects(
      catalog.commitTableMetadata(
        firstId, first.metadataLocation, outsideLocation,
      ),
      { icebergCode: 'INVALID_METADATA' },
    );
    await assert.rejects(
      catalog.prepareTableMetadata(
        { namespace: ['events'], name: 'nested' },
        schema,
        { location: join(warehouse, 'events', 'first', 'nested') },
      ),
      { icebergCode: 'INVALID_ARGUMENT' },
    );

    const relocated = structuredClone(first.metadata);
    relocated.location = join(warehouse, 'events', 'second');
    await assert.rejects(
      catalog.commitTableMetadata(
        firstId, first.metadataLocation, relocated,
      ),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  },
);

test('refreshes external metadata pointers before checking location overlap',
  async (t) => {
    const { catalog } = await workspace(t);
    const changedId = { namespace: ['events'], name: 'changed' };
    const writerId = { namespace: ['events'], name: 'writer' };
    const changed = await catalog.createTable(changedId, schema);
    await catalog.createTable(writerId, schema);
    const externalMetadata = structuredClone(changed.metadata);
    externalMetadata['last-updated-ms'] = 2;
    const path = join(
      fileURLToPath(changed.metadata.location),
      'metadata',
      'external.metadata.json',
    );
    await writeFile(path, stringifyIcebergJson(externalMetadata));
    const metadataLocation = pathToFileURL(path).href;
    catalog.db.prepare(
      'UPDATE iceberg_tables SET metadata_location = ? WHERE ' +
        'catalog_name = ? AND table_namespace = ? AND table_name = ?',
    ).run(metadataLocation, 'iceberg', 'events', 'changed');

    const writer = await catalog.loadTable(writerId);
    await writer.append([{ id: 1n }], { format: 'avro' });

    const indexed = catalog.db.prepare(
      'SELECT metadata_location, table_location FROM ' +
        'iceberg_catalog_table_locations WHERE catalog_name = ? AND ' +
        'table_namespace = ? AND table_name = ?',
    ).get('iceberg', 'events', 'changed');
    assert.equal(indexed.metadata_location, metadataLocation);
    assert.equal(indexed.table_location, changed.metadata.location);
    assert.equal(
      catalog.db.prepare(
        'SELECT 1 FROM iceberg_catalog_table_location_dirty WHERE ' +
          'catalog_name = ? AND table_namespace = ? AND table_name = ?',
      ).get('iceberg', 'events', 'changed'),
      undefined,
    );
  },
);

test('purge refuses metadata that points outside the warehouse', async (t) => {
  const { root, catalog } = await workspace(t);
  const id = { namespace: ['events'], name: 'purge' };
  const table = await catalog.createTable(id, schema);
  const external = join(root, 'keep.txt');
  const externalMetadata = join(root, 'outside.metadata.json');
  await writeFile(external, 'keep');
  await writeFile(externalMetadata, stringifyIcebergJson(table.metadata));
  await assert.rejects(
    catalog.registerTable(
      { namespace: ['events'], name: 'external' },
      pathToFileURL(externalMetadata),
    ),
    { icebergCode: 'INVALID_METADATA' },
  );
  const malicious = structuredClone(table.metadata);
  malicious['metadata-log'].push({
    'timestamp-ms': 1n,
    'metadata-file': pathToFileURL(external).href,
  });
  await writeFile(
    new URL(table.metadataLocation),
    stringifyIcebergJson(malicious),
  );

  await assert.rejects(
    catalog.dropTable(id, { purge: true }),
    { icebergCode: 'INVALID_METADATA' },
  );
  assert.equal(await readFile(external, 'utf8'), 'keep');
  assert.equal(await catalog.tableOrViewExists(id), true);
});

test('registration and purge reject snapshot files owned by another table',
  async (t) => {
    const { catalog, warehouse } = await workspace(t);
    const ownerId = { namespace: ['events'], name: 'owner' };
    const victimId = { namespace: ['events'], name: 'victim' };
    const owner = await catalog.createTable(ownerId, schema);
    const withData = await owner.append([{ id: 1n }], { format: 'avro' });
    const ownerManifest = withData.metadata.snapshots.at(-1)['manifest-list'];
    const victim = await catalog.createTable(victimId, schema);
    const victimWithData = await victim.append(
      [{ id: 2n }], { format: 'avro' },
    );
    const manifestList = victimWithData.metadata.snapshots.at(-1)[
      'manifest-list'
    ];
    const malicious = structuredClone(victimWithData.metadata);
    malicious.snapshots.at(-1)['manifest-list'] = ownerManifest;
    malicious.location = join(warehouse, 'events', 'incoming-table');
    const incomingMetadata = join(warehouse, 'incoming.metadata.json');
    await writeFile(
      new URL(victimWithData.metadataLocation),
      stringifyIcebergJson(malicious),
    );
    await writeFile(incomingMetadata, stringifyIcebergJson(malicious));

    await assert.rejects(
      catalog.registerTable(
        { namespace: ['events'], name: 'alias' },
        pathToFileURL(incomingMetadata),
      ),
      { icebergCode: 'INVALID_METADATA' },
    );
    await assert.rejects(
      catalog.dropTable(victimId, { purge: true }),
      { icebergCode: 'INVALID_METADATA' },
    );
    await access(new URL(ownerManifest));
    await access(new URL(manifestList));
    assert.equal(await catalog.tableOrViewExists(victimId), true);
    assert.equal(await catalog.tableOrViewExists(ownerId), true);
  },
);
