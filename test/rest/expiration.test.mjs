import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  RestCatalog,
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';

const identifier = { namespace: ['test'], name: 'events' };
const location = 'file:///warehouse/events';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

function table() {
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

const version = (number) => location + '/metadata/v' + number + '.json';
const response = (metadata, number) => new Response(stringifyIcebergJson({
  metadata,
  'metadata-location': version(number),
}));

test('REST expiration replans after a concurrent tag commit', async () => {
  const metadata = table();
  let revision = 1;
  const commits = [];
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    metadataLocationGuard: (metadataLocation) => ({
      type: 'assert-revision', metadataLocation,
    }),
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return Response.json({});
      }
      if (request.method === 'GET') {
        return response(metadata, revision);
      }

      const { requirements, updates } = parseIcebergJson(request.body);
      commits.push({ requirements, updates });
      if (revision === 1) {
        metadata.refs.keep = { type: 'tag', 'snapshot-id': 1n };
        revision++;
      }
      assert.equal(requirements.at(-1).type, 'assert-revision');
      if (requirements.at(-1).metadataLocation !== version(revision)) {
        return Response.json({
          error: { type: 'CommitFailedException', message: 'Stale metadata' },
        }, { status: 409 });
      }
      const ids = updates[0]['snapshot-ids'];
      metadata.snapshots = metadata.snapshots.filter(
        (snapshot) => !ids.some((id) => BigInt(id) === snapshot['snapshot-id']),
      );
      return response(metadata, ++revision);
    },
  });
  const result = await catalog.expireSnapshots(identifier, { olderThan: 4 });
  assert.deepEqual(
    commits.map(({ requirements }) => requirements.at(-1).metadataLocation),
    [version(1), version(2)],
  );
  assert.deepEqual(commits.map(({ updates }) => updates), [
    [{ action: 'remove-snapshots', 'snapshot-ids': [1, 2] }],
    [{ action: 'remove-snapshots', 'snapshot-ids': [2] }],
  ]);
  assert.equal(result.metadata.refs.keep['snapshot-id'], 1n);
  assert.deepEqual(
    result.metadata.snapshots.map((snapshot) => snapshot['snapshot-id']),
    [1n, 3n],
  );
});

test('REST expiration without a guard allows only a no-op', async () => {
  const metadata = table();
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    async fetch(url, request) {
      assert.equal(request.method, 'GET');
      return url.pathname === '/v1/config'
        ? Response.json({})
        : response(metadata, 1);
    },
  });
  const result = await catalog.expireSnapshots(identifier, { olderThan: 1 });
  assert.equal(result.metadata.snapshots.length, 3);
  await assert.rejects(catalog.expireSnapshots(identifier, { olderThan: 4 }), {
    icebergCode: 'UNSUPPORTED_FEATURE',
    message: 'REST snapshot expiration requires a metadata location guard',
  });
});
