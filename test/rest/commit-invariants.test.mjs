import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { defineSchema, optional, required } from '../../dist/index.js';
import { applyTableCommit } from '../../dist/entrypoints/rest.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { RestTransactionDraft } from '../../dist/catalog/rest/transaction/draft.js';

async function create(t, formatVersion) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-rest-commit-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return LocalTable.create(root, defineSchema([required('id', 'int')]), {
    formatVersion,
  });
}

test('v1 schema registration leaves the current schema unchanged', async (t) => {
  const { metadata } = await create(t, 1);
  const schema = {
    ...defineSchema([required('id', 'int'), optional('added', 'string')]),
    'schema-id': 1,
  };
  const add = { action: 'add-schema', schema };
  const registered = applyTableCommit(metadata, [], [add]);
  assert.deepEqual(registered.schema, metadata.schema);
  assert.equal(registered['current-schema-id'], 0);
  const selected = applyTableCommit(metadata, [], [
    add, { action: 'set-current-schema', 'schema-id': -1 },
  ]);
  assert.deepEqual(selected.schema, schema);
  assert.equal(selected['current-schema-id'], 1);
});

test('v1 rejects named refs while preserving main updates', async (t) => {
  const table = await create(t, 1);
  const { metadata } = await table.append([{ id: 1 }], { format: 'avro' });
  const update = {
    action: 'set-snapshot-ref', type: 'tag', 'ref-name': 'stable',
    'snapshot-id': metadata['current-snapshot-id'],
  };
  assert.throws(() => applyTableCommit(metadata, [], [update]),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(() => applyTableCommit(metadata, [], [
    { action: 'remove-snapshot-ref', 'ref-name': 'stable' },
  ]), { icebergCode: 'UNSUPPORTED_FEATURE' });
  const result = applyTableCommit(metadata, [], [
    { ...update, 'ref-name': 'main', type: 'branch' },
  ]);
  assert.equal(result['current-snapshot-id'], update['snapshot-id']);
});

test('a pending cherry-pick prevents early transaction completion', async (t) => {
  const table = await create(t, 2);
  const { metadata, metadataLocation } = await table.append([{ id: 1 }], {
    format: 'avro', stageOnly: true,
  });
  const draft = new RestTransactionDraft({
    metadata, metadataLocation, config: {}, storageCredentials: [],
  }, metadata.location, localFileIO);
  draft.updateProperties({ a: 'b' }, []);
  const id = metadata.snapshots[0]['snapshot-id'];
  const pending = draft.cherryPick(id);
  assert.throws(() => draft.finish(), /pending transaction operation/);
  await pending;
  assert.ok(draft.finish().updates.some((update) =>
    update.action === 'set-snapshot-ref' && update['snapshot-id'] === id));
});
