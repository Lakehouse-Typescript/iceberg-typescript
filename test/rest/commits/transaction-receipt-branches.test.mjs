import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetadata } from '../../../dist/index.js';
import {
  RestDraftMetadata,
} from '../../../dist/catalog/rest/transaction/metadata.js';
import {
  finishDraft,
  matchesDraft,
  matchesSnapshotReceipt,
  matchesSnapshots,
  referencesStagedFiles,
} from '../../../dist/catalog/rest/transaction/receipt.js';

const location = 's3://warehouse/receipt-table';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

function metadata(formatVersion = 3) {
  return createMetadata(location, schema, { formatVersion });
}

function response(value) {
  return {
    metadata: value,
    metadataLocation: `${location}/metadata/v1.metadata.json`,
    config: {},
    storageCredentials: [],
  };
}

function draft(value) {
  return new RestDraftMetadata(value, value['table-uuid']);
}

test('builds create and guarded REST commit requirements', () => {
  const base = metadata();
  const created = new RestDraftMetadata(
    base, 'created-uuid', { kind: 'create' },
  );
  assert.deepEqual(finishDraft(response(base), created, 'created-uuid', {
    creating: true,
    replacing: false,
    guardTable: false,
    metadataLocationGuard: false,
  }).requirements, [{ type: 'assert-create' }]);

  const changed = draft(base);
  changed.changedSchemas.set(0, {});
  changed.changedSpecs.set(0, {});
  changed.changedSortOrders.set(0, {});
  changed.updates.push({ action: 'add-schema' });
  changed.lastAssignedPartitionId = 1001;
  changed.readBranches.add('dev');
  base.refs = { dev: { type: 'branch', 'snapshot-id': 9n } };
  const result = finishDraft(response(base), changed, base['table-uuid'], {
    creating: false,
    replacing: true,
    guardTable: false,
    metadataLocationGuard: true,
  });
  assert.equal(
    result.expectedMetadataLocation, response(base).metadataLocation,
  );
  assert.ok(result.requirements.some(({ type }) =>
    type === 'assert-last-assigned-field-id'));
  assert.ok(result.requirements.some(({ type }) =>
    type === 'assert-last-assigned-partition-id'));
  assert.deepEqual(result.requirements.filter(({ type }) =>
    type === 'assert-ref-snapshot-id').map(({ ref }) => ref), ['main', 'dev']);

  const versionFour = metadata(4);
  const guarded = finishDraft(response(versionFour), draft(versionFour),
    versionFour['table-uuid'], {
      creating: false,
      replacing: false,
      guardTable: true,
      metadataLocationGuard: true,
    });
  assert.equal(guarded.expectedMetadataLocation,
    response(versionFour).metadataLocation);
  assert.equal(finishDraft(response(base), draft(base), base['table-uuid'], {
    creating: false,
    replacing: false,
    guardTable: false,
    metadataLocationGuard: false,
  }).expectedMetadataLocation, undefined);
  assert.throws(() => finishDraft({ ...response(base), metadataLocation: '' },
    draft(base), base['table-uuid'], {
      creating: false,
      replacing: true,
      guardTable: false,
      metadataLocationGuard: true,
    }), { icebergCode: 'INVALID_RESPONSE' });

  const legacy = metadata(1);
  const legacyDraft = draft(legacy);
  legacyDraft.updates.push({ action: 'set-properties', updates: {} });
  finishDraft(response(legacy), legacyDraft, legacy['table-uuid'], {
    creating: false,
    replacing: false,
    guardTable: false,
    metadataLocationGuard: false,
  });

  const v4 = metadata(4);
  delete v4.refs;
  delete v4['default-sort-order-id'];
  const v4Draft = draft(v4);
  v4Draft.changedProperties.add('write.v4.manifest-layout');
  const v4Commit = finishDraft(response(v4), v4Draft, v4['table-uuid'], {
    creating: false,
    replacing: false,
    guardTable: false,
    metadataLocationGuard: true,
  });
  assert.equal(v4Commit.expectedMetadataLocation,
    response(v4).metadataLocation);

  const receiptOnly = draft(base);
  receiptOnly.receipts.push({});
  assert.equal(finishDraft(response(base), receiptOnly, base['table-uuid'], {
    creating: false,
    replacing: false,
    guardTable: false,
    metadataLocationGuard: true,
  }).expectedMetadataLocation, undefined);
});

test('matches unchanged drafts and recorded schema, spec, and order changes', () => {
  const base = metadata();
  base.properties = { owner: 'team' };
  base.refs = { dev: { type: 'branch', 'snapshot-id': 9n } };
  const current = response(base);
  const changed = draft(base);
  changed.changedSchemas.set(0, base.schemas[0]);
  changed.changedSpecs.set(0, base['partition-specs'][0]);
  changed.changedSortOrders.set(0, base['sort-orders'][0]);
  changed.changedProperties.add('owner');
  changed.writtenBranches.add('dev');
  assert.equal(
    matchesDraft(current, current, changed, base['table-uuid'], false), true,
  );
  assert.equal(matchesDraft(current, current, draft(base), 'wrong-uuid', false),
    false);
  assert.equal(matchesDraft({ ...current, metadataLocation: undefined },
    current, draft(base), base['table-uuid'], true), false);
  assert.equal(matchesDraft(current, current, draft(base),
    base['table-uuid'], true), true);

  const wrongVersion = draft(base);
  wrongVersion.state['format-version'] = 4;
  assert.equal(matchesDraft(current, current, wrongVersion,
    base['table-uuid'], false), false);

  const wrongProperty = draft(base);
  wrongProperty.changedProperties.add('owner');
  wrongProperty.state.properties.owner = 'other';
  assert.equal(matchesDraft(current, current, wrongProperty,
    base['table-uuid'], false), false);

  const wrongRef = draft(base);
  wrongRef.writtenBranches.add('dev');
  wrongRef.state.refs.dev['snapshot-id'] = 10n;
  assert.equal(matchesDraft(current, current, wrongRef,
    base['table-uuid'], false), false);
});

test('matches sort-order defaults and changed schema fallback lists', () => {
  const base = metadata(1);
  base.schema = base.schemas[0];
  delete base.schemas;
  const current = structuredClone(base);
  delete current['sort-orders'];
  delete current['default-sort-order-id'];
  const changed = draft(base);
  changed.changedSchemas.set(0, base.schema);
  changed.changedSortOrders.set(0, { 'order-id': 0, fields: [] });
  assert.equal(matchesDraft(response(current), response(base), changed,
    base['table-uuid'], false), true);

  const mismatch = draft(base);
  mismatch.changedSchemas.set(9, base.schema);
  assert.equal(matchesDraft(response(base), response(base), mismatch,
    base['table-uuid'], false), false);

  const legacy = metadata(1);
  delete legacy['default-sort-order-id'];
  delete legacy['sort-orders'];
  const legacyDraft = draft(legacy);
  legacyDraft.changedSortOrders.set(0, { 'order-id': 0, fields: [] });
  assert.equal(matchesDraft(response(legacy), response(legacy), legacyDraft,
    legacy['table-uuid'], false), true);
});

test('rejects changed schema IDs, partition IDs, and sort orders', () => {
  const base = metadata();

  const schemaCandidate = structuredClone(base);
  schemaCandidate.schemas.push({
    ...schemaCandidate.schemas[0],
    'schema-id': 1,
  });
  schemaCandidate['current-schema-id'] = 1;
  const schemaDraft = draft(base);
  schemaDraft.changedSchemas.set(0, base.schemas[0]);
  assert.equal(matchesDraft(response(schemaCandidate), response(base),
    schemaDraft, base['table-uuid'], false), false);

  const specCandidate = structuredClone(base);
  specCandidate['partition-specs'].push({
    ...specCandidate['partition-specs'][0],
    'spec-id': 1,
  });
  specCandidate['default-spec-id'] = 1;
  const specDraft = draft(base);
  specDraft.changedSpecs.set(0, base['partition-specs'][0]);
  assert.equal(matchesDraft(response(specCandidate), response(base),
    specDraft, base['table-uuid'], false), false);

  const fieldBase = structuredClone(base);
  fieldBase['partition-specs'][0].fields = [{
    'source-id': 1,
    'field-id': 1000,
    name: 'by_id',
    transform: 'identity',
  }];
  const fieldDraft = draft(fieldBase);
  fieldDraft.changedSpecs.set(0, {
    ...fieldBase['partition-specs'][0],
    fields: [{
      ...fieldBase['partition-specs'][0].fields[0], 'field-id': 1001,
    }],
  });
  assert.equal(matchesDraft(response(fieldBase), response(fieldBase),
    fieldDraft, base['table-uuid'], false), false);

  const orderCandidate = structuredClone(base);
  orderCandidate['sort-orders'].push({
    ...orderCandidate['sort-orders'][0],
    'order-id': 1,
  });
  orderCandidate['default-sort-order-id'] = 1;
  const orderDraft = draft(base);
  orderDraft.changedSortOrders.set(0, base['sort-orders'][0]);
  assert.equal(matchesDraft(response(orderCandidate), response(base),
    orderDraft, base['table-uuid'], false), false);

  const changedOrder = draft(base);
  changedOrder.changedSortOrders.set(0, {
    ...base['sort-orders'][0],
    fields: [{
      'source-id': 1,
      transform: 'identity',
      direction: 'asc',
      'null-order': 'nulls-first',
    }],
  });
  assert.equal(matchesDraft(response(base), response(base), changedOrder,
    base['table-uuid'], false), false);
});

test('matches staged snapshot receipts and detects staged files', () => {
  const base = metadata();
  const snapshot = {
    'snapshot-id': 7n,
    'schema-id': 0,
    'parent-snapshot-id': null,
    'sequence-number': 1n,
    'first-row-id': 0n,
    'added-rows': 1n,
    'manifest-list': `${location}/metadata/snap-7.avro`,
    'root-manifest': `${location}/metadata/root-7.avro`,
  };
  base.snapshots = [structuredClone(snapshot)];
  const staged = draft(base);
  staged.receipts.push({ snapshot, keys: undefined });
  const current = response(base);

  assert.equal(
    matchesSnapshots(current, staged, base['table-uuid'], true), true,
  );
  assert.equal(matchesSnapshotReceipt(current, staged, base['table-uuid'], {
    mode: { kind: 'create' },
    metadataLocationGuard: true,
  }), true);
  assert.equal(matchesSnapshotReceipt(current, staged, base['table-uuid'], {}),
    true);
  assert.equal(
    referencesStagedFiles(current, staged, base['table-uuid']), true,
  );
  assert.equal(referencesStagedFiles(current, draft(base), base['table-uuid']),
    false);

  const changed = structuredClone(base);
  changed.snapshots[0]['added-rows'] = 2n;
  assert.equal(matchesSnapshots(response(changed), staged,
    base['table-uuid'], false), false);
  assert.equal(referencesStagedFiles(response(changed), staged,
    'wrong-uuid'), false);

  const withoutSequence = structuredClone(snapshot);
  withoutSequence['snapshot-id'] = 8n;
  delete withoutSequence['sequence-number'];
  const noSequenceMetadata = structuredClone(base);
  noSequenceMetadata.snapshots.push(structuredClone(withoutSequence));
  const noSequenceDraft = draft(noSequenceMetadata);
  noSequenceDraft.receipts.push({ snapshot: withoutSequence, keys: undefined });
  assert.equal(matchesSnapshots(response(noSequenceMetadata), noSequenceDraft,
    base['table-uuid'], false), true);
});
