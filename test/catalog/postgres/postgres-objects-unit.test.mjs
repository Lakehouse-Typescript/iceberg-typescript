import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { PostgreSQLCatalogObjects } from
  '../../../dist/catalog/sql/postgres/catalog/objects.js';
import { functionDefinitionId } from '../../../dist/function-metadata/index.js';
import { parseViewMetadataObject } from '../../../dist/catalog/view.js';
import { stringifyIcebergJson } from '../../../dist/index.js';

const id = { namespace: ['analytics'], name: 'sample' };
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function definition(sql = 'SELECT id') {
  return {
    schema,
    representations: [{ type: 'sql', dialect: 'spark', sql }],
    defaultNamespace: id.namespace,
    summary: {},
    properties: {},
  };
}

function storedView(warehouse) {
  return parseViewMetadataObject({
    'view-uuid': '8f775f42-880d-4b03-a637-27ca3ab067c1',
    'format-version': 1,
    location: join(warehouse, 'views', 'sample'),
    schemas: [schema],
    'current-version-id': 1,
    properties: {},
    versions: [{
      'version-id': 1,
      'schema-id': 0,
      'timestamp-ms': 1n,
      summary: {},
      representations: [{ type: 'sql', dialect: 'spark', sql: 'SELECT id' }],
      'default-namespace': id.namespace,
    }],
    'version-log': [{ 'timestamp-ms': 1n, 'version-id': 1 }],
  });
}

class TestObjects extends PostgreSQLCatalogObjects {
  constructor(warehouse = 'file:///warehouse/') {
    super({ async query() { return { rows: [], rowCount: null }; } },
      'main', warehouse, false, true);
    this.objects = new Map();
    this.staged = new Map();
    this.version = 0;
  }

  async requireViewSupport() {}

  async readMetadata(key, kind) {
    const entry = this.objects.get(`${kind}:${key.slice(1).join('.')}`);
    if (!entry) {
      throw Object.assign(new Error(`Missing ${kind}`), {
        icebergCode: 'CATALOG_NOT_FOUND',
      });
    }
    return entry;
  }

  async writeObjectMetadata(version, metadata, publish) {
    const location = `file:///warehouse/metadata/${String(version)
      .padStart(5, '0')}-${++this.version}.metadata.json`;
    this.staged.set(location, metadata);
    await publish(location);
    return location;
  }

  async insert(key, kind, location) {
    this.objects.set(`${kind}:${key.slice(1).join('.')}`, {
      metadata: this.staged.get(location),
      metadataLocation: location,
    });
  }

  async confirmPublication(_key, _kind, _location, _policy, publish) {
    return publish();
  }

  async swapPointer(key, kind, expected, location) {
    const objectKey = `${kind}:${key.slice(1).join('.')}`;
    const current = this.objects.get(objectKey);
    if (!current || current.metadataLocation !== expected) {
      throw Object.assign(new Error('Metadata pointer changed'), {
        icebergCode: 'COMMIT_CONFLICT',
      });
    }
    this.objects.set(objectKey, {
      metadata: this.staged.get(location),
      metadataLocation: location,
    });
  }
}

const functionDefinition = {
  parameters: [{ name: 'value', type: 'int' }],
  returnType: 'int',
  representations: [{
    type: 'sql',
    dialect: 'spark',
    sql: 'value + 1',
  }],
  deterministic: true,
};

test(
  'creates, loads, replaces, commits, and rolls back PostgreSQL views',
  async () => {
  const catalog = new TestObjects();
  const created = await catalog.createView(id, definition());
  assert.equal(created.metadata['current-version-id'], 1);
  const loaded = await catalog.loadView(id, {
    expectedUuid: created.metadata['view-uuid'],
  });
  assert.equal(loaded.metadataLocation, created.metadataLocation);
  await assert.rejects(
    catalog.loadView(id, { expectedUuid: 'different' }),
    { icebergCode: 'COMMIT_BASE_REPLACED' },
  );

  const replaced = await catalog.replaceView(id, definition('SELECT id + 1'), {
    expectedMetadataLocation: created.metadataLocation,
    now: 2n,
  });
  assert.equal(replaced.metadata['current-version-id'], 2);
  assert.equal(replaced.metadata.versions[1].representations[0].sql,
    'SELECT id + 1');

  const committed = await catalog.commitViewMetadata({
    identifier: id,
    expectedMetadataLocation: replaced.metadataLocation,
    metadata: {
      ...replaced.metadata,
      properties: { owner: 'analytics' },
    },
  });
  assert.equal(committed.metadata.properties.owner, 'analytics');

  const rolledBack = await catalog.rollbackView(id, 1, {
    expectedMetadataLocation: committed.metadataLocation,
    now: 3n,
  });
  assert.equal(rolledBack.metadata['current-version-id'], 1);
  await assert.rejects(
    catalog.replaceView(id, definition(), {
      expectedMetadataLocation: created.metadataLocation,
    }),
    { icebergCode: 'COMMIT_CONFLICT' },
  );
  await assert.rejects(catalog.rollbackView(id, -1), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  },
);

test('registers a PostgreSQL view from its metadata file', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-pg-view-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const metadata = storedView(directory);
  const path = join(directory, 'view.metadata.json');
  await writeFile(path, stringifyIcebergJson(metadata));
  const catalog = new TestObjects(directory);
  catalog.staged.set(path, metadata);

  const registered = await catalog.registerView(id, path);
  assert.deepEqual(registered.metadata, metadata);
  assert.equal(registered.metadataLocation, path);
  assert.equal(
    (await catalog.loadView(id)).metadata['view-uuid'],
    metadata['view-uuid'],
  );
});

test(
  'creates, replaces, loads, and rolls back PostgreSQL function metadata',
  async () => {
  const catalog = new TestObjects();
  const created = await catalog.createFunction(id, [functionDefinition], {
    now: 1n,
    secure: true,
    doc: 'Increment an integer',
  });
  const signature = functionDefinitionId(['int']);
  assert.equal(created.metadata.secure, true);
  assert.equal((await catalog.loadFunction(id)).metadataLocation,
    created.metadataLocation);

  const replaced = await catalog.replaceFunction(
    id,
    signature,
    {
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'value + 2',
      }],
      deterministic: false,
    },
    { expectedMetadataLocation: created.metadataLocation, now: 2n },
  );
  const definitionAfterReplace = replaced.metadata.definitions[0];
  assert.equal(definitionAfterReplace['current-version-id'], 2);
  assert.equal(definitionAfterReplace.versions[1].representations[0].sql,
    'value + 2');
  assert.equal(definitionAfterReplace.versions[1].deterministic, false);

  const rolledBack = await catalog.rollbackFunction(id, signature, 1, {
    expectedMetadataLocation: replaced.metadataLocation,
    now: 3n,
  });
  assert.equal(rolledBack.metadata.definitions[0]['current-version-id'], 1);
  await assert.rejects(
    catalog.replaceFunction(id, signature, {
      representations: [],
    }, { expectedMetadataLocation: created.metadataLocation }),
    { icebergCode: 'COMMIT_CONFLICT' },
  );
  },
);
