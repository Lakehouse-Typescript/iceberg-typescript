import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createMetadata, parseIcebergJson, RestCatalog, stringifyIcebergJson,
} from '../../dist/index.js';
import {
  bucket, day, identity, partitionBy,
} from '../../dist/entrypoints/metadata.js';
import { applyTableCommit } from '../../dist/entrypoints/rest.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { RestTransactionDraft } from
  '../../dist/catalog/rest/transaction/draft.js';
import { paths } from '../writes/append-files-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: true },
    {
      id: 3, name: 'event', required: true,
      type: {
        type: 'struct',
        fields: [{ id: 4, name: 'at', type: 'timestamp', required: true }],
      },
    },
  ],
};

function currentSpec(metadata) {
  return metadata['partition-specs'].find(
    (spec) => spec['spec-id'] === metadata['default-spec-id'],
  );
}

test('evolves partition specs with helpers and preserves older files', async (t) => {
  const { table: location } = await paths(t);
  let table = await LocalTable.create(location, schema, {
    formatVersion: 2,
    partitionSpec: partitionBy(schema, [identity('region')]),
  });
  const first = { id: 1n, region: 'west', event: { at: 0n } };
  const second = { id: 2n, region: 'east', event: { at: 86_400_000_000n } };
  table = await table.append([first], { format: 'avro' });
  table = await table.updatePartitionSpec([
    identity('region'), day(['event', 'at'], 'event_day'),
  ]);
  assert.deepEqual(currentSpec(table.metadata).fields, [
    { 'source-id': 2, 'field-id': 1000, name: 'region', transform: 'identity' },
    { 'source-id': 4, 'field-id': 1001, name: 'event_day', transform: 'day' },
  ]);
  table = await table.append([second], { format: 'avro' });
  const rows = await Array.fromAsync(table.scan());
  assert.deepEqual(rows.sort((a, b) => Number(a.id - b.id)), [first, second]);

  const previous = table.metadataLocation;
  await assert.rejects(table.updatePartitionSpec([day('missing')]), {
    icebergCode: 'INVALID_ARGUMENT',
    message: /Unknown partition column missing/,
  });
  assert.equal((await table.refresh()).metadataLocation, previous);

  table = await table.updatePartitionSpec([]);
  table = await table.updatePartitionSpec([
    { 'source-id': 2, name: 'region', transform: 'identity' },
    day(['event', 'at'], 'event_day'),
  ]);
  assert.deepEqual(
    currentSpec(table.metadata).fields.map((field) => field['field-id']),
    [1000, 1001],
  );
});

test('binds helper fields in REST updates and transaction replay', async () => {
  let current = createMetadata('s3://warehouse/events', schema, {
    formatVersion: 2,
    partitionSpec: partitionBy(schema, [identity('region')]),
  });
  let revision = 1;
  const response = () => new Response(stringifyIcebergJson({
    metadata: current,
    'metadata-location': `s3://warehouse/events/metadata/v${revision}.json`,
  }));
  const catalog = await RestCatalog.connect('https://catalog.invalid', {
    fileIO: () => assert.fail('opened storage for metadata edits'),
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return new Response('{}');
      }
      if (request.method === 'GET') {
        return response();
      }
      const commit = parseIcebergJson(request.body);
      current = applyTableCommit(current, commit.requirements, commit.updates);
      revision++;
      return response();
    },
  });
  const identifier = { namespace: ['test'], name: 'events' };
  const updated = await catalog.updatePartitionSpec(identifier, [
    identity('region'), day(['event', 'at'], 'event_day'),
  ]);
  assert.deepEqual(
    currentSpec(updated.metadata).fields.map((field) => field['source-id']),
    [2, 4],
  );

  const loaded = await catalog.loadTable(identifier);
  const next = await loaded.updatePartitionSpec([
    identity('region'), day(['event', 'at'], 'event_day'), bucket('id', 8),
  ]);
  assert.equal(currentSpec(next.metadata).fields[2].name, 'id_bucket');

  const base = {
    metadata: structuredClone(current),
    metadataLocation: next.metadataLocation,
    config: {},
    storageCredentials: [],
  };
  const draft = new RestTransactionDraft(
    base, base.metadata.location, undefined, undefined, {}, true,
  );
  draft.updatePartitionSpec([
    identity('region'), day(['event', 'at'], 'event_day'),
  ]);
  const replay = new RestTransactionDraft(
    structuredClone(base), base.metadata.location,
  );
  await draft.replayOnto(replay);
  assert.deepEqual(
    currentSpec(replay.metadata.state).fields.map((field) => field['field-id']),
    [1000, 1001],
  );
});
