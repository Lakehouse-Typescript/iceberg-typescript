import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RestTransactionDraft } from
  '../../../dist/catalog/rest/transaction/draft.js';
import { buildInitialMetadata } from '../../../dist/metadata/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const location = 's3://warehouse/events/records';

function response(properties = {}) {
  const metadata = buildInitialMetadata(location, schema, {
    formatVersion: 2,
    now: 1,
    properties,
  }).metadata;
  return {
    metadata,
    metadataLocation: `${location}/metadata/v1.metadata.json`,
    config: {},
    storageCredentials: [],
  };
}

test('replays REST metadata edits and emits guarded commit requirements',
  async () => {
    const base = response({ keep: 'yes', remove: 'old' });
    const draft = new RestTransactionDraft(
      base,
      location,
      undefined,
      undefined,
      { metadataLocationGuard: true },
      true,
    );
    assert.throws(() => draft.table, { icebergCode: 'UNSUPPORTED_FEATURE' });

    draft.updateSchema(base.metadata.schemas[0]);
    draft.updateProperties({ keep: 'yes' }, ['absent']);
    draft.updatePartitionSpec([]);
    draft.updateSortOrder([]);
    draft.upgrade(2);
    draft.updateSchema({
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'label', type: 'string', required: false },
      ],
    });
    draft.updateProperties({ added: 'new' }, ['remove']);
    draft.updatePartitionSpec([{
      'source-id': 1,
      name: 'by_id',
      transform: 'bucket[4]',
    }]);
    draft.updateSortOrder([{
      'source-id': 1,
      transform: 'identity',
      direction: 'asc',
      'null-order': 'nulls-first',
    }]);
    draft.upgrade(3);

    const replayed = new RestTransactionDraft(
      { ...base, metadata: structuredClone(base.metadata) },
      location,
    );
    await draft.replayOnto(replayed);
    assert.equal(replayed.metadata.state['format-version'], 3);
    assert.equal(replayed.metadata.state.properties.added, 'new');
    assert.equal(replayed.metadata.state.properties.remove, undefined);
    assert.equal(replayed.metadata.state['current-schema-id'], 1);
    assert.equal(draft.hasSnapshotReceipt, false);
    assert.equal(draft.referencesStagedFiles(base), false);
    assert.equal(draft.matchesReceipt(base), false);

    const committed = replayed.finish(true);
    assert.ok(committed.requirements.some((item) =>
      item.type === 'assert-last-assigned-field-id'));
    assert.ok(committed.updates.some((item) =>
      item.action === 'add-spec'));
    await draft.cleanup(false);
    assert.throws(
      () => draft.updateProperties({ after: 'close' }),
      { icebergCode: 'INVALID_OPERATION' },
    );
  });

test('creates and replaces tables through REST draft modes', () => {
  const base = response({ keep: 'old', remove: 'old' });
  const creating = new RestTransactionDraft(
    base,
    location,
    undefined,
    undefined,
    { mode: { kind: 'create' } },
  );
  const createCommit = creating.finish();
  assert.equal(createCommit.requirements[0].type, 'assert-create');
  assert.ok(createCommit.updates.some((item) =>
    item.action === 'assign-uuid'));

  const replacement = structuredClone(base.metadata);
  replacement.location = `${location}-replacement`;
  replacement.properties = { keep: 'new', added: 'new' };
  const replacing = new RestTransactionDraft(
    base,
    location,
    undefined,
    undefined,
    { mode: { kind: 'replace', state: replacement } },
  );
  assert.equal(replacing.replacesTable, true);
  const replaceCommit = replacing.finish();
  assert.ok(replaceCommit.updates.some((item) =>
    item.action === 'set-location'));
  assert.ok(replaceCommit.updates.some((item) =>
    item.action === 'remove-properties'));

  assert.throws(
    () => new RestTransactionDraft({
      ...base,
      metadata: { ...base.metadata, 'table-uuid': undefined },
    }, location),
    { icebergCode: 'INVALID_METADATA' },
  );
});

test('rejects REST row writes without writable storage consistently', async () => {
  const base = response();
  const draft = new RestTransactionDraft(base, location);
  const predicate = { op: 'true' };
  const writes = [
    () => draft.append([{ id: 1 }]),
    () => draft.appendFiles([]),
    () => draft.appendManifests([]),
    () => draft.replacePartitions([{ id: 1 }]),
    () => draft.overwriteFiles(predicate, []),
    () => draft.deleteWhere(predicate),
    () => draft.removeFiles(['s3://warehouse/data.parquet']),
    () => draft.removeDanglingDeletes(),
    () => draft.deletePositions([]),
    () => draft.deleteEqual(['id'], []),
    () => draft.rowDelta({}),
    () => draft.rewriteFiles({}),
    () => draft.updateWhere(predicate, {}),
    () => draft.mergeInto([]),
    () => draft.rewritePositionDeleteFiles(),
    () => draft.convertEqualityDeletes(),
    () => draft.rewriteManifests(),
  ];
  for (const write of writes) {
    await assert.rejects(write, { icebergCode: 'UNSUPPORTED_FEATURE' });
  }
  await draft.removeFiles([]);
  await assert.rejects(
    draft.compact({ partialProgress: true }),
    { icebergCode: 'INVALID_OPERATION' },
  );
  await assert.rejects(
    draft.finalizeV4Upgrade(),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
});
