import assert from 'node:assert/strict';
import { test } from 'node:test';
import { encodeAvro } from '../../dist/avro/index.js';
import { parseAvroHeader } from '../../dist/avro/container/header.js';
import { buildInitialMetadata } from '../../dist/metadata/index.js';
import {
  hasLegacyInlineSpecs,
  hasLegacySpecs,
  needsCatalogSpecRepair,
  recoverLegacySpecs,
} from '../../dist/manifests/legacy-specs.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

function legacyTable(snapshots = []) {
  const metadata = buildInitialMetadata('file:///warehouse/table', schema, {
    formatVersion: 1,
    now: 1,
  }).metadata;
  const [spec] = metadata['partition-specs'];
  delete metadata['partition-specs'];
  delete metadata['default-spec-id'];
  metadata['partition-spec'] = spec.fields;
  metadata.snapshots = snapshots;
  return metadata;
}

function manifestBytes(metadata) {
  return encodeAvro(
    { type: 'record', name: 'empty', fields: [] }, [], metadata,
  );
}

function inlineTable() {
  return legacyTable([{
    'snapshot-id': 1n,
    'timestamp-ms': 1,
    manifests: ['file:///warehouse/manifest.avro'],
  }]);
}

test('recognizes legacy spec metadata with inline and listed manifests', () => {
  const empty = legacyTable();
  assert.equal(hasLegacySpecs(empty), false);
  assert.equal(hasLegacyInlineSpecs(empty), false);
  delete empty.snapshots;
  assert.equal(hasLegacySpecs(empty), false);
  assert.equal(hasLegacyInlineSpecs(empty), false);

  const listed = legacyTable([{
    'snapshot-id': 1n,
    'timestamp-ms': 1,
    'manifest-list': 'file:///warehouse/manifest-list.avro',
  }]);
  assert.equal(hasLegacySpecs(listed), true);
  assert.equal(hasLegacyInlineSpecs(listed), false);

  const inline = legacyTable([{
    'snapshot-id': 1n,
    'timestamp-ms': 1,
    manifests: ['file:///warehouse/manifest.avro'],
  }]);
  assert.equal(hasLegacySpecs(inline), true);
  assert.equal(hasLegacyInlineSpecs(inline), true);
});

test(
  'recovers legacy defaults without reading an empty selected history',
  async () => {
    const metadata = legacyTable([{
      'snapshot-id': 1n,
      'timestamp-ms': 1,
      manifests: ['file:///warehouse/unused.avro'],
    }]);
    const recovered = await recoverLegacySpecs({
      async read() {
        assert.fail('selected history has no manifests');
      },
    }, metadata, { snapshots: [], requireKnownIds: true });

    assert.equal(recovered['default-spec-id'], 0);
    assert.deepEqual(recovered['partition-specs'], [
      { 'spec-id': 0, fields: [] },
    ]);
    assert.equal(needsCatalogSpecRepair(recovered), false);
  },
);

test('rejects a truncated inline legacy manifest header', async () => {
  const complete = manifestBytes({
    'format-version': '1',
    'partition-spec': '[]',
  });
  const header = parseAvroHeader(complete, true);
  const truncated = complete.subarray(0, header.offset - 16);
  await assert.rejects(
    recoverLegacySpecs({
      async read() { return truncated; },
    }, inlineTable()),
    { icebergCode: 'CORRUPT_DATA' },
  );
});

test('validates legacy manifest versions and partition metadata', async () => {
  await assert.rejects(
    recoverLegacySpecs({
      async read() {
        return manifestBytes({
          'format-version': '2',
          'partition-spec': '[]',
        });
      },
    }, inlineTable()),
    /Expected an Iceberg v1 manifest/,
  );
  await assert.rejects(
    recoverLegacySpecs({
      async read() { return manifestBytes({ 'format-version': '1' }); },
    }, inlineTable()),
    /Missing partition spec/,
  );

  const recovered = await recoverLegacySpecs({
    async read() { return manifestBytes({ 'partition-spec': '[]' }); },
  }, inlineTable());
  assert.equal(recovered['default-spec-id'], 0);
});
