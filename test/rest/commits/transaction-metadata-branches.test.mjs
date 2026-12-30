import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetadata } from '../../../dist/index.js';
import {
  RestDraftMetadata,
  replayTableOperations,
  verifyReplaySchema,
} from '../../../dist/catalog/rest/transaction/metadata.js';
import { ENCRYPTION_KEY_ID } from
  '../../../dist/table/properties.js';

const location = 's3://warehouse/transaction-table';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: true, type: 'int' }],
};

function metadata(formatVersion = 3) {
  return createMetadata(location, schema, { formatVersion });
}

test(
  'replays operations only against matching table identity and schema',
  async () => {
    const before = metadata();
    const current = structuredClone(before);
    const draft = [];

    verifyReplaySchema(before, current);
    await replayTableOperations(before, current, [
      (target) => target.push('first'),
      async (target) => target.push('second'),
    ], draft);
    assert.deepEqual(draft, ['first', 'second']);

    const changedSchema = structuredClone(current);
    changedSchema.schemas[0].fields[0].name = 'value';
    assert.throws(() => verifyReplaySchema(before, changedSchema), {
      message: /transaction schema changed/,
    });

    const changedUuid = structuredClone(current);
    changedUuid['table-uuid'] = 'replacement';
    await assert.rejects(
      replayTableOperations(before, changedUuid, [], []),
      /table changed during the REST transaction/,
    );
    const changedLocation = structuredClone(current);
    changedLocation.location += '/moved';
    await assert.rejects(
      replayTableOperations(before, changedLocation, [], []),
      /table changed during the REST transaction/,
    );
  },
);

test('initializes create and replacement metadata drafts', () => {
  const initial = metadata();
  initial.properties = { owner: 'tests' };
  const created = new RestDraftMetadata(
    initial, 'new-table', { kind: 'create' },
  );
  assert.equal(created.updates[0].action, 'assign-uuid');
  assert.ok(created.updates.some(({ action }) => action === 'set-location'));
  assert.equal(created.changedProperties.has('owner'), true);

  const base = metadata(3);
  base.refs = { main: { type: 'branch', 'snapshot-id': 4n } };
  base.properties = { owner: 'old', removed: 'yes' };
  const replacement = metadata(4);
  replacement.location = `${location}/replacement`;
  replacement.properties = { owner: 'new', added: 'yes' };
  const replaced = new RestDraftMetadata(base, 'new-table', {
    kind: 'replace',
    state: replacement,
  });
  const actions = replaced.updates.map(({ action }) => action);
  assert.ok(actions.includes('upgrade-format-version'));
  assert.ok(actions.includes('remove-snapshot-ref'));
  assert.ok(actions.includes('set-location'));
  assert.ok(actions.includes('set-properties'));
  assert.ok(actions.includes('remove-properties'));
  assert.deepEqual([...replaced.changedProperties].sort(), [
    'added', 'owner', 'removed',
  ]);

  const invalid = metadata();
  invalid['default-sort-order-id'] = 99;
  assert.throws(
    () => new RestDraftMetadata(invalid, 'new-table', { kind: 'create' }),
    /missing its default sort order/,
  );

  const legacy = metadata(1);
  delete legacy['default-sort-order-id'];
  delete legacy['sort-orders'];
  delete legacy.properties;
  const defaulted = new RestDraftMetadata(
    legacy, 'new-table', { kind: 'create' },
  );
  assert.equal(defaulted.changedProperties.size, 0);

  const missingOrder = metadata();
  missingOrder['default-sort-order-id'] = 99;
  missingOrder['sort-orders'] = [];
  assert.throws(() => new RestDraftMetadata(metadata(), 'new-table', {
    kind: 'replace',
    state: missingOrder,
  }), /missing its default sort order/);
});

test(
  'adds missing schemas, specs, and sort orders during table replacement',
  () => {
    const base = metadata(1);
    delete base.schemas;
    delete base['last-partition-id'];
    delete base['sort-orders'];
    base.refs = { main: { type: 'branch', 'snapshot-id': 4n } };

    const replacement = metadata(4);
    const addedSchema = {
      ...replacement.schemas[0],
      'schema-id': 1,
      fields: [
        ...replacement.schemas[0].fields,
        { id: 2, name: 'value', required: false, type: 'string' },
      ],
    };
    replacement.schemas = [replacement.schemas[0], addedSchema];
    replacement['current-schema-id'] = 1;
    replacement['partition-specs'].push({
      'spec-id': 1,
      fields: [{
        'source-id': 1,
        'field-id': 1000,
        name: 'id_bucket',
        transform: 'bucket[4]',
      }],
    });
    replacement['default-spec-id'] = 1;
    replacement['sort-orders'].push({
      'order-id': 1,
      fields: [{
        'source-id': 1,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-first',
      }],
    });
    replacement['default-sort-order-id'] = 1;

    const draft = new RestDraftMetadata(base, 'replacement', {
      kind: 'replace',
      state: replacement,
    });
    assert.equal(draft.lastAssignedPartitionId, 999);
    assert.deepEqual(draft.updates.filter(({ action }) => [
      'add-schema', 'add-spec', 'add-sort-order',
    ].includes(action)).map(({ action }) => action), [
      'add-schema', 'add-spec', 'add-sort-order',
    ]);
  },
);

test('records schema, property, partition, and sort-order edits', () => {
  const base = metadata();
  const draft = new RestDraftMetadata(base, base['table-uuid']);
  assert.equal(draft.updateSchema(() => undefined), undefined);
  assert.equal(draft.updateSchema(base.schemas[0]), undefined);

  const extended = structuredClone(base.schemas[0]);
  extended.fields.push({
    id: 2, name: 'value', required: false, type: 'string',
  });
  draft.updateSchema(extended);
  assert.equal(draft.state['current-schema-id'], 1);
  assert.ok(draft.updates.some(({ action }) => action === 'add-schema'));
  draft.updateSchema(base.schemas[0]);
  assert.equal(draft.state['current-schema-id'], 0);

  draft.updateProperties({ owner: 'new', added: 'yes' }, ['missing']);
  draft.updateProperties({ owner: 'new' }, ['added']);
  assert.deepEqual([...draft.changedProperties].sort(), ['added', 'owner']);
  assert.throws(() => draft.updateProperties({
    'format-version': '4',
  }), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => draft.updateProperties({ owner: 1 }), {
    icebergCode: 'INVALID_ARGUMENT',
  });

  const protectedState = metadata(4);
  protectedState.properties = { [ENCRYPTION_KEY_ID]: 'key-1' };
  const protectedDraft = new RestDraftMetadata(
    protectedState, protectedState['table-uuid'],
  );
  assert.throws(() => protectedDraft.updateProperties({
    [ENCRYPTION_KEY_ID]: 'key-2',
  }), { icebergCode: 'INVALID_OPERATION' });

  const partitionBase = metadata();
  const partition = new RestDraftMetadata(
    partitionBase, partitionBase['table-uuid'],
  );
  partition.updatePartitionSpec([]);
  const fields = [{
    'source-id': 1,
    name: 'id_bucket',
    transform: 'bucket[4]',
  }];
  partition.updatePartitionSpec(fields);
  assert.ok(partition.updates.some(({ action }) => action === 'add-spec'));
  partition.state['default-spec-id'] = 0;
  partition.updatePartitionSpec(fields);
  assert.equal(partition.state['default-spec-id'], 1);

  const sortBase = metadata();
  const sort = new RestDraftMetadata(sortBase, sortBase['table-uuid']);
  sort.updateSortOrder([]);
  const order = [{
    'source-id': 1,
    transform: 'identity',
    direction: 'asc',
    'null-order': 'nulls-first',
  }];
  sort.updateSortOrder(order);
  assert.ok(sort.updates.some(({ action }) => action === 'add-sort-order'));
  sort.state['default-sort-order-id'] = 0;
  sort.updateSortOrder(order);
  assert.equal(sort.state['default-sort-order-id'], 1);

  const legacy = metadata(1);
  const legacyDraft = new RestDraftMetadata(
    legacy, legacy['table-uuid'],
  );
  const legacySchema = structuredClone(legacy.schema);
  legacySchema.fields.push({
    id: 2, name: 'value', required: false, type: 'string',
  });
  legacyDraft.updateSchema(legacySchema);
  assert.equal(legacyDraft.state.schema['schema-id'], 1);
  legacyDraft.updatePartitionSpec([{
    'source-id': 1, name: 'identity', transform: 'identity',
  }]);
  assert.ok(legacyDraft.state['partition-spec']);
  legacyDraft.updateSortOrder([{
    'source-id': 1,
    transform: 'identity',
    direction: 'asc',
    'null-order': 'nulls-first',
  }]);
});

test('upgrades metadata and records staged and committed snapshots', () => {
  const base = metadata(2);
  const draft = new RestDraftMetadata(base, base['table-uuid']);
  draft.upgrade(2);
  assert.deepEqual(draft.updates, []);
  draft.upgrade(3);
  assert.ok(draft.updates.some(
    ({ action }) => action === 'upgrade-format-version',
  ));

  const snapshot = {
    'snapshot-id': 11n,
    'timestamp-ms': 100,
    'sequence-number': 1,
    'first-row-id': 0n,
    'added-rows': 2n,
    'manifest-list': 'metadata/manifest-list.avro',
    summary: { operation: 'append' },
  };
  const key = {
    'key-id': 'key-1',
    'encrypted-key-metadata': 'wrapped',
    'encrypted-by-id': 'kms-1',
  };
  draft.recordSnapshot(draft.state, 'main', {
    snapshot,
    staged: [],
    keys: { added: [key] },
  });
  assert.equal(draft.state['last-sequence-number'], 1);
  assert.equal(draft.state['next-row-id'], 2n);
  assert.equal(draft.state['current-snapshot-id'], 11n);
  assert.equal(draft.state.refs.main['snapshot-id'], 11n);
  assert.deepEqual(draft.state['encryption-keys'], [key]);
  assert.equal(draft.writtenBranches.has('main'), true);

  const stagedBase = metadata(3);
  const staged = new RestDraftMetadata(stagedBase, stagedBase['table-uuid']);
  const stagedSnapshot = { ...snapshot, 'snapshot-id': 12n };
  staged.recordSnapshot(stagedBase, 'audit', {
    snapshot: stagedSnapshot,
    staged: [],
    keys: undefined,
  }, true);
  assert.equal(staged.writtenBranches.has('audit'), false);
  assert.equal(staged.readBranches.has('audit'), true);
  assert.equal(staged.state.refs.audit, undefined);

  const auditBase = metadata(3);
  delete auditBase['snapshot-log'];
  const audit = new RestDraftMetadata(
    auditBase, auditBase['table-uuid'],
  );
  const auditSnapshot = { ...snapshot, 'snapshot-id': 13n };
  delete auditSnapshot['sequence-number'];
  delete auditSnapshot['first-row-id'];
  delete auditSnapshot['added-rows'];
  audit.recordSnapshot(auditBase, 'audit', {
    snapshot: auditSnapshot,
    staged: [],
    keys: undefined,
  });
  assert.equal(audit.state['current-snapshot-id'], null);
  assert.equal(audit.state.refs.audit['snapshot-id'], 13n);
  assert.equal(audit.state['snapshot-log'], undefined);

  assert.throws(() => staged.recordSnapshot(stagedBase, 'main', {
    snapshot: { ...snapshot, 'added-rows': undefined },
    staged: [],
    keys: undefined,
  }), { icebergCode: 'INTERNAL_ERROR' });
});

test('defaults absent metadata collections and identifiers', () => {
  const base = metadata(3);
  delete base.properties;
  const replacement = metadata(4);
  delete replacement.properties;
  delete replacement['default-sort-order-id'];
  const replaced = new RestDraftMetadata(base, 'replacement', {
    kind: 'replace',
    state: replacement,
  });
  assert.ok(replaced.updates.some(
    ({ action }) => action === 'set-default-sort-order',
  ));

  const legacy = metadata(1);
  delete legacy.schemas;
  const legacyDraft = new RestDraftMetadata(legacy, legacy['table-uuid']);
  const extended = structuredClone(legacy.schema);
  extended.fields.push({
    id: 2, name: 'value', required: false, type: 'string',
  });
  legacyDraft.updateSchema(extended);
  assert.equal(legacyDraft.state.schema['schema-id'], 1);

  const empty = metadata();
  delete empty.properties;
  const propertyDraft = new RestDraftMetadata(empty, empty['table-uuid']);
  propertyDraft.updateProperties({}, ['missing']);
  assert.deepEqual(propertyDraft.state.properties, {});

  const sorts = metadata();
  delete sorts['sort-orders'];
  delete sorts['default-sort-order-id'];
  const sortDraft = new RestDraftMetadata(sorts, sorts['table-uuid']);
  sortDraft.updateSortOrder([]);
  assert.deepEqual(sortDraft.updates, []);

  const withoutEmptyOrder = metadata();
  withoutEmptyOrder['sort-orders'] = [{
    'order-id': 4,
    fields: [{
      'source-id': 1,
      transform: 'identity',
      direction: 'asc',
      'null-order': 'nulls-first',
    }],
  }];
  withoutEmptyOrder['default-sort-order-id'] = 4;
  const newEmptyOrder = new RestDraftMetadata(
    withoutEmptyOrder, withoutEmptyOrder['table-uuid'],
  );
  newEmptyOrder.updateSortOrder([]);
  assert.ok(newEmptyOrder.updates.some(
    ({ action }) => action === 'add-sort-order',
  ));

  const withoutSnapshots = metadata();
  delete withoutSnapshots.snapshots;
  delete withoutSnapshots['snapshot-log'];
  const snapshot = {
    'snapshot-id': 14n,
    'timestamp-ms': 100,
    'manifest-list': 'metadata/manifest-list.avro',
    summary: { operation: 'append' },
  };
  const snapshots = new RestDraftMetadata(
    withoutSnapshots, withoutSnapshots['table-uuid'],
  );
  snapshots.recordSnapshot(withoutSnapshots, 'main', {
    snapshot,
    staged: [],
  });
  assert.deepEqual(snapshots.state.snapshots, [snapshot]);
  assert.deepEqual(snapshots.state['snapshot-log'], [{
    'snapshot-id': 14n,
    'timestamp-ms': 100,
  }]);
});
