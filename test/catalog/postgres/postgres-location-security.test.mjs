import assert from 'node:assert/strict';
import { access, writeFile } from 'node:fs/promises';
import { test } from 'node:test';
import { stringifyIcebergJson } from '../../../dist/index.js';
import { PostgreSQLCatalog } from '../../../dist/entrypoints/sql.js';
import {
  connectionString,
  fixture,
  schema,
} from '../postgres-catalog-fixture.mjs';

test(
  'PostgreSQL purge rejects snapshot files owned by another table',
  { skip: !connectionString },
  async (t) => {
    const { db, warehouse } = await fixture(t);
    const catalog = await PostgreSQLCatalog.open(db, { warehouse });
    await catalog.createNamespace(['events']);

    const ownerId = { namespace: ['events'], name: 'owner' };
    const victimId = { namespace: ['events'], name: 'victim' };
    const owner = await catalog.createTable(ownerId, schema);
    const ownerWithData = await owner.append(
      [{ id: 1n }],
      { format: 'avro' },
    );
    const ownerManifest = ownerWithData.metadata.snapshots.at(-1)[
      'manifest-list'
    ];
    const victim = await catalog.createTable(victimId, schema);
    const victimWithData = await victim.append(
      [{ id: 2n }],
      { format: 'avro' },
    );
    const victimManifest = victimWithData.metadata.snapshots.at(-1)[
      'manifest-list'
    ];
    const malicious = structuredClone(victimWithData.metadata);
    malicious.snapshots.at(-1)['manifest-list'] = ownerManifest;
    await writeFile(
      new URL(victimWithData.metadataLocation),
      stringifyIcebergJson(malicious),
    );

    await assert.rejects(
      catalog.dropTable(victimId, { purge: true }),
      { icebergCode: 'INVALID_METADATA' },
    );
    await access(new URL(ownerManifest));
    await access(new URL(victimManifest));
    assert.equal(await catalog.tableOrViewExists(victimId), true);
    assert.equal(await catalog.tableOrViewExists(ownerId), true);
  },
);
