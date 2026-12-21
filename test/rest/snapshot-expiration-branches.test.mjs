import assert from 'node:assert/strict';
import test from 'node:test';
import {
  RestCatalog,
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { applyTableCommit } from '../../dist/entrypoints/rest.js';

const identifier = { namespace: ['test'], name: 'events' };
const location = 'file:///warehouse/events';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function metadata() {
  return {
    ...createMetadata(location, schema, { formatVersion: 2 }),
    'current-snapshot-id': 3n,
    'last-sequence-number': 3n,
    snapshots: [1n, 2n, 3n].map((id) => ({
      'snapshot-id': id,
      'sequence-number': id,
      'timestamp-ms': Number(id),
      'manifest-list': location + '/metadata/snap-' + id + '.avro',
      ...(id > 1n && { 'parent-snapshot-id': id - 1n }),
    })),
    refs: { main: { type: 'branch', 'snapshot-id': 3n } },
  };
}

async function catalogWithMetadata(
  value, includeLocation = true, options = {},
) {
  return RestCatalog.connect('https://catalog.invalid', {
    ...options,
    async fetch(url) {
      if (url.pathname === '/v1/config') {
        return Response.json({});
      }
      return new Response(stringifyIcebergJson({
        metadata: value,
        ...(includeLocation && {
          'metadata-location': location + '/metadata/v1.json',
        }),
      }));
    },
  });
}

async function catalogApplyingExpirationCommits(
  value, options = {}, afterApply,
) {
  let revision = 1;
  return RestCatalog.connect('https://catalog.invalid', {
    ...options,
    allowLocalFileIO: true,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return Response.json({});
      }
      if (request.method === 'GET') {
        return new Response(stringifyIcebergJson({
          metadata: value,
          'metadata-location': location + `/metadata/v${revision}.json`,
        }));
      }
      const commit = parseIcebergJson(request.body);
      Object.assign(value, applyTableCommit(
        value, commit.requirements, commit.updates,
      ));
      afterApply?.(value);
      revision++;
      return new Response(stringifyIcebergJson({
        metadata: value,
        'metadata-location': location + `/metadata/v${revision}.json`,
      }));
    },
  });
}

test('rejects unsupported REST snapshot cleanup levels', async () => {
  const catalog = await catalogWithMetadata(metadata());
  await assert.rejects(
    catalog.expireSnapshots(identifier, {
      olderThan: 4,
      cleanupLevel: 'invalid',
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});

test('requires a table UUID for REST snapshot expiration', async () => {
  const value = createMetadata(location, schema, { formatVersion: 1 });
  delete value['table-uuid'];
  const catalog = await catalogWithMetadata(value);
  await assert.rejects(
    catalog.expireSnapshots(identifier, { olderThan: 4, cleanupLevel: 'none' }),
    { icebergCode: 'INVALID_METADATA' },
  );
});

test('REST expiration preserves files without storage access by default', async () => {
  const value = metadata();
  value.properties = { ...value.properties, 'gc.enabled': 'false' };
  let commits = 0;
  const catalog = await catalogApplyingExpirationCommits(value, {
    fileIO() {
      throw new Error('File I/O should not be used');
    },
  }, () => commits++);
  await assert.rejects(
    catalog.expireSnapshots(identifier, { olderThan: 4, cleanupLevel: 'all' }),
    /gc.enabled=true/,
  );
  assert.equal(commits, 0);
  const result = await catalog.expireSnapshots(identifier, { olderThan: 4 });
  assert.equal(commits, 1);
  assert.deepEqual(
    result.metadata.snapshots.map((s) => s['snapshot-id']), [3n],
  );
});

test('requires a metadata location before local file cleanup', async () => {
  const catalog = await catalogWithMetadata(metadata(), false);
  await assert.rejects(
    catalog.expireSnapshots(identifier, { olderThan: 4, cleanupLevel: 'all' }),
    { icebergCode: 'INVALID_RESPONSE' },
  );
});

test('requires writable file I/O for REST snapshot cleanup', async () => {
  const catalog = await catalogWithMetadata(metadata(), true, {
    fileIO: async () => ({ read: async () => new Uint8Array() }),
  });
  await assert.rejects(
    catalog.expireSnapshots(identifier, {
      olderThan: 4,
      cleanupLevel: 'metadata-only',
    }),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
});

test('requires a metadata location before guarded expiration commits', async () => {
  const catalog = await catalogWithMetadata(metadata(), false, {
    metadataLocationGuard: () => ({
      type: 'assert-table-uuid',
      uuid: 'table-uuid',
    }),
  });
  await assert.rejects(
    catalog.expireSnapshots(identifier, {
      olderThan: 4,
      cleanupLevel: 'none',
    }),
    { icebergCode: 'INVALID_RESPONSE' },
  );
});

test('requires a metadata location before cleaning expired metadata', async () => {
  const catalog = await catalogWithMetadata(metadata(), false);
  await assert.rejects(
    catalog.expireSnapshots(identifier, {
      olderThan: 4,
      cleanupLevel: 'none',
      cleanExpiredMetadata: true,
    }),
    { icebergCode: 'INVALID_RESPONSE' },
  );
});

test('guards expiration when snapshot refs are absent', async () => {
  const value = metadata();
  delete value.refs;
  let revision = 1;
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return Response.json({});
      }
      if (request.method === 'GET') {
        return new Response(stringifyIcebergJson({
          metadata: value,
          'metadata-location': location + `/metadata/v${revision}.json`,
        }));
      }
      const commit = parseIcebergJson(request.body);
      Object.assign(value, applyTableCommit(
        value, commit.requirements, commit.updates,
      ));
      revision++;
      return new Response(stringifyIcebergJson({
        metadata: value,
        'metadata-location': location + `/metadata/v${revision}.json`,
      }));
    },
  });
  const result = await catalog.expireSnapshots(identifier, {
    olderThan: 4,
    cleanupLevel: 'none',
  });
  assert.deepEqual(
    result.metadata.snapshots.map(({ 'snapshot-id': id }) => id),
    [3n],
  );
});

test('includes the metadata location guard in expiration commits', async () => {
  const value = metadata();
  const guardedLocations = [];
  const catalog = await catalogApplyingExpirationCommits(value, {
    metadataLocationGuard: (metadataLocation) => {
      guardedLocations.push(metadataLocation);
      return {
        type: 'assert-table-uuid',
        uuid: value['table-uuid'],
      };
    },
  });
  const result = await catalog.expireSnapshots(identifier, {
    olderThan: 4,
    cleanupLevel: 'none',
  });
  assert.deepEqual(guardedLocations, [location + '/metadata/v1.json']);
  assert.deepEqual(
    result.metadata.snapshots.map(({ 'snapshot-id': id }) => id),
    [3n],
  );
});

test('removes unreferenced schemas when pruning expired metadata', async () => {
  const value = createMetadata(location, schema, { formatVersion: 1 });
  delete value.snapshots;
  delete value['current-snapshot-id'];
  delete value.refs;
  const [oldSchema] = value.schemas;
  value.schemas = [oldSchema, { ...oldSchema, 'schema-id': 1 }];
  value['current-schema-id'] = 1;
  delete value['partition-specs'];
  const catalog = await catalogApplyingExpirationCommits(value);

  const result = await catalog.expireSnapshots(identifier, {
    olderThan: 4,
    cleanupLevel: 'none',
    cleanExpiredMetadata: true,
  });
  assert.deepEqual(
    result.metadata.schemas.map(({ 'schema-id': id }) => id),
    [1],
  );
});

test('removes unreferenced partition specs when schemas use legacy metadata',
  async () => {
    const value = createMetadata(location, schema, { formatVersion: 1 });
    delete value.snapshots;
    delete value.schemas;
    value['partition-specs'] = [
      { 'spec-id': 0, fields: [] },
      { 'spec-id': 1, fields: [] },
    ];
    value['default-spec-id'] = 1;
    const catalog = await catalogApplyingExpirationCommits(value);

    const result = await catalog.expireSnapshots(identifier, {
      olderThan: 4,
      cleanupLevel: 'none',
      cleanExpiredMetadata: true,
    });
    assert.deepEqual(
      result.metadata['partition-specs'].map(({ 'spec-id': id }) => id),
      [1],
    );
  },
);

test('rejects expiration after the table UUID changes during a retry',
  async () => {
    const value = metadata();
    let revision = 1;
    let commits = 0;
    const catalog = await RestCatalog.connect(
      'https://catalog.invalid',
      {
        async fetch(url, request) {
          if (url.pathname === '/v1/config') {
            return Response.json({});
          }
          if (request.method === 'GET') {
            return new Response(stringifyIcebergJson({
              metadata: value,
              'metadata-location': location +
                `/metadata/v${revision}.json`,
            }));
          }
          commits++;
          value['table-uuid'] = '00000000-0000-4000-8000-000000000002';
          revision++;
          return Response.json({
            error: {
              type: 'CommitFailedException',
              message: 'Concurrent metadata update',
            },
          }, { status: 409 });
        },
      },
    );

    await assert.rejects(
      catalog.expireSnapshots(identifier, {
        olderThan: 4,
        cleanupLevel: 'none',
      }),
      { icebergCode: 'COMMIT_BASE_REPLACED' },
    );
    assert.equal(commits, 1);
  },
);

test('does not confirm expiration while partition stats retain a snapshot',
  async () => {
    const value = metadata();
    value.properties = {
      'commit.status-check.num-retries': '0',
    };
    value['partition-statistics'] = [{
      'snapshot-id': 1n,
      'statistics-path': location + '/metadata/snapshot-1.puffin',
      'file-size-in-bytes': 0n,
    }];
    const catalog = await catalogApplyingExpirationCommits(
      value,
      {},
      (table) => {
        table['partition-statistics'] = [{
          'snapshot-id': 1n,
          'statistics-path': location + '/metadata/snapshot-1.puffin',
          'file-size-in-bytes': 0n,
        }];
      },
    );

    await assert.rejects(
      catalog.expireSnapshots(identifier, {
        olderThan: 4,
        cleanupLevel: 'none',
      }),
      { icebergCode: 'COMMIT_STATE_UNKNOWN' },
    );
  },
);
