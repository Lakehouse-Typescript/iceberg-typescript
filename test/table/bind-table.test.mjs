import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  bindTable, defineSchema, isRegisterableCatalog, isRegisterableViewCatalog,
  isRenamableViewCatalog, isTransactionalCatalog, isUnregisterableCatalog,
  optional, required,
} from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = defineSchema([
  required('id', 'long', { id: 11 }),
  optional('detail', { type: 'struct', fields: [
    required('name', 'string', { id: 15 }),
    optional('tags', { type: 'list', element: 'string', elementId: 18 }),
  ] }),
  optional('attributes', {
    type: 'map', key: 'string', value: 'int', keyId: 20, valueId: 21,
  }),
]);

const contract = defineSchema([
  required('id', 'long', { id: 1 }),
  optional('detail', { type: 'struct', fields: [
    required('name', 'string'),
    optional('tags', { type: 'list', element: 'string' }),
  ] }),
  optional('attributes', { type: 'map', key: 'string', value: 'int' }),
]);

async function create(t) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-bound-table-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return LocalTable.create(directory, schema, {
    formatVersion: 3,
    properties: { 'commit.retry.min-wait-ms': '0' },
  });
}

test('createBound validates the schema before creating a table', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-create-bound-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  await assert.rejects(LocalTable.createBound(directory, { ...schema }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.deepEqual(await readdir(directory), []);
  const bound = await LocalTable.createBound(directory, schema, {
    formatVersion: 3,
  });
  assert.equal(bound.table.metadata['format-version'], 3);
  assert.equal(bound.table.schema.fields[0].id, 11);
  const written = await bound.append([{ id: 7n }]);
  const reopened = await LocalTable.openBound(directory, contract);
  for (const events of [written, reopened]) {
    assert.deepEqual(await Array.fromAsync(events.scan().select(['id'])), [
      { id: 7n },
    ]);
  }
});

test('selected nullable fields stay present in rows and vectors', async (t) => {
  const bound = bindTable(await create(t), contract);
  const events = await bound.append([{ id: 7n }]);
  const selected = events.scan().select(['id', 'detail.name']);
  const rows = [{ id: 7n, detail: null }];
  assert.deepEqual(await Array.fromAsync(selected), rows);
  assert.deepEqual(await Array.fromAsync(selected.rowBatches()), [rows]);
  assert.deepEqual(await Array.fromAsync(selected.columns()), [
    { rowCount: 1, columns: { id: [7n], detail: [null] } },
  ]);
  assert.deepEqual(await Array.fromAsync(selected.select([])), [{}]);
});

test('openBound checks persisted fields and binds their table IDs', async (t) => {
  const table = await create(t);
  const bound = await LocalTable.openBound(table.directory, contract);
  assert.equal(bound.table.schema.fields[0].id, 11);
  const written = await bound.append([{ id: 9007199254740993n }]);
  const reopened = await LocalTable.openBound(table.directory, contract);
  assert.deepEqual(await Array.fromAsync(reopened.scan().select(['id'])), [
    { id: 9007199254740993n },
  ]);
  assert.equal(
    reopened.table.metadataVersion, written.table.metadataVersion,
  );
  await assert.rejects(
    LocalTable.openBound(table.directory, defineSchema([
      required('id', 'int'),
    ])),
    { icebergCode: 'SCHEMA_MISMATCH' },
  );
});

test('defined schemas own and freeze nested values', () => {
  const defaultValue = ['one'];
  const definition = defineSchema([
    optional('tags', { type: 'list', element: 'string' }, {
      initialDefault: defaultValue,
    }),
  ]);
  defaultValue.push('two');
  assert.deepEqual(definition.fields[0]['initial-default'], ['one']);
  assert.ok(Object.isFrozen(definition));
  assert.ok(Object.isFrozen(definition.fields));
  assert.ok(Object.isFrozen(definition.fields[0].type));
  assert.ok(Object.isFrozen(definition.fields[0]['initial-default']));
  assert.throws(() => { definition.fields[0].name = 'renamed'; }, TypeError);
});

test('binds names to table IDs and preserves operations', async (t) => {
  const table = await create(t);
  assert.throws(() => bindTable(table, { ...contract }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  const bound = bindTable(table, contract);
  const rows = [{ id: 7n, detail: { name: 'a', tags: ['x'] },
    attributes: new Map([['count', 2]]) }];
  const written = await bound.append(rows, { format: 'avro' });
  assert.deepEqual(await Array.fromAsync(written.scan()), rows);
  assert.deepEqual(await Array.fromAsync(written.scan().select(['id'])), [
    { id: 7n },
  ]);
  assert.deepEqual(await Array.fromAsync(written.scan().rowBatches()), [rows]);
  assert.equal((await written.scan().planFiles()).length, 1);
  assert.ok((await Array.fromAsync(written.scan().columns())).length > 0);
  assert.strictEqual(written.table.schema.fields[0].id, 11);
});

test('binds schemas from another package entry point', async (t) => {
  const table = await create(t);
  const other = await import(
    '../../dist/metadata/schema/define-schema.js?copy'
  );
  const foreign = other.defineSchema([other.required('id', 'long')]);
  assert.doesNotThrow(() => bindTable(table, foreign));
  assert.throws(() => bindTable(table, structuredClone(foreign)), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('bound counts and extrema follow the declared paths and snapshot', async (t) => {
  let table = await create(t);
  table = await table.updateSchema((edit) => edit.addColumn(
    'detail.name', 'int',
  ));
  table = await table.append([
    { id: 1n, detail: { name: 'z' }, 'detail.name': 10 },
    { id: 2n, detail: null, 'detail.name': 20 },
    { id: 3n, detail: { name: 'a' }, 'detail.name': 30 },
  ]);
  const bound = bindTable(table, contract);
  const requests = [
    { op: 'count' }, { op: 'count-null', column: 'detail.name' },
    { op: 'min', column: 'detail.name' }, { op: 'max', column: 'id' },
  ];
  const options = { filter: (row) => row.id < 3n };
  assert.equal(await bound.countRows(options), 2n);
  assert.deepEqual(await bound.aggregate(requests, options), [2n, 1n, 'z', 2n]);
  assert.deepEqual(await bound.aggregate(requests, { filter: () => false }),
    [0n, 0n, null, null]);
  const where = { op: 'eq', column: 'detail.name', value: 'a' };
  const query = bound.scan({ where, columns: ['detail.name'] });
  assert.deepEqual(await Array.fromAsync(query), [{ detail: { name: 'a' } }]);
  assert.deepEqual((await query.planFiles())[0].scanContext.where.column,
    ['detail', 'name']);
  assert.equal(await bound.countRows({ where }), 1n);
  const expression = {
    op: 'eq', left: { type: 'reference', name: 'detail.name' },
    right: { type: 'literal', value: 'z' },
  };
  assert.deepEqual(await bound.aggregate(requests, {
    where: { op: 'or', predicates: [where, expression] },
  }), [2n, 0n, 'a', 3n]);
  const exact = bindTable(table, defineSchema([
    optional('detail.name', 'int'),
  ]));
  assert.deepEqual(await exact.aggregate([
    { op: 'max', column: 'detail.name' },
  ]), [30]);
});

test('bound paths keep their shape with case-insensitive reads', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-bound-dots-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const definition = defineSchema([
    required('DETAIL.NAME', 'int'),
    required('detail', {
      type: 'struct', fields: [required('name', 'string')],
    }),
  ]);
  const table = await LocalTable.create(dir, definition);
  const saved = await table.append([
    { 'DETAIL.NAME': 5, detail: { name: 'ok' } },
  ], { format: 'avro' });
  const bound = bindTable(saved, definition);
  const options = { caseSensitive: false };
  assert.deepEqual(await bound.aggregate([
    { op: 'min', column: 'detail.name' },
    { op: 'min', column: 'DETAIL.NAME' },
  ], options), ['ok', 5]);
  assert.deepEqual(await Array.fromAsync(bound.scan({
    ...options, columns: ['detail.name'],
    where: { op: 'eq', column: 'detail.name', value: 'ok' },
  })), [{ detail: { name: 'ok' } }]);
});

test('extra data fields cannot change bound metadata types', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-bound-metadata-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const definition = defineSchema([
    required('id', 'int'), required('_file', 'int'), required('_POS', 'string'),
  ]);
  const table = await LocalTable.create(dir, definition);
  const rows = [{ id: 1, _file: 5, _POS: 'text' }];
  const saved = await table.append(rows, { format: 'avro' });
  const partial = bindTable(saved, defineSchema([required('id', 'int')]));
  const mismatch = { icebergCode: 'SCHEMA_MISMATCH' };
  await assert.rejects(Array.fromAsync(partial.scan().select(['_file'])),
    mismatch);
  await assert.rejects(Array.fromAsync(partial.scan({
    columns: [['_pos']], caseSensitive: false,
  })), mismatch);
  await assert.rejects(partial.countRows({
    where: { op: 'not-null', column: '_file' },
  }), mismatch);
  assert.deepEqual(await Array.fromAsync(partial.scan().select(['_pos'])),
    [{ _pos: 0n }]);
  const explicit = bindTable(saved, definition);
  assert.deepEqual(await Array.fromAsync(explicit.scan().select(['_file'])),
    [{ _file: 5 }]);
});

test('checks nested types and requiredness when binding', async (t) => {
  const table = await create(t);
  const wrong = defineSchema([
    required('id', 'long'),
    optional('detail', { type: 'struct', fields: [required('name', 'int')] }),
  ]);
  assert.throws(() => bindTable(table, wrong), {
    icebergCode: 'SCHEMA_MISMATCH',
  });
  const requiredDetail = defineSchema([
    required('detail', {
      type: 'struct', fields: [required('name', 'string')],
    }),
  ]);
  assert.throws(() => bindTable(table, requiredDetail), {
    icebergCode: 'SCHEMA_MISMATCH',
  });
});

test('accepts additions and rejects renames on refresh and scan', async (t) => {
  let table = await create(t);
  table = await table.append([{ id: 1n }], { format: 'avro' });
  const oldSnapshot = table.metadata['current-snapshot-id'];
  const bound = bindTable(table, contract);
  const extended = await table.updateSchema((edit) =>
    edit.addColumn('region', 'string'));
  const refreshed = await bound.refresh();
  assert.equal(refreshed.table.schema.fields.at(-1).name, 'region');
  const renamed = await extended.updateSchema((edit) =>
    edit.renameColumn('id', 'key'));
  await assert.rejects(bound.refresh(), { icebergCode: 'SCHEMA_MISMATCH' });
  const renamedBound = bindTable(renamed, defineSchema([
    required('key', 'long'),
  ]));
  const earlier = { snapshotId: oldSnapshot };
  await assert.rejects(renamedBound.countRows(earlier),
    { icebergCode: 'SCHEMA_MISMATCH' });
  await assert.rejects(renamedBound.aggregate([{ op: 'count' }], earlier),
    { icebergCode: 'SCHEMA_MISMATCH' });
  await assert.rejects(
    Array.fromAsync(renamedBound.scan().useSnapshot(oldSnapshot)),
    { icebergCode: 'SCHEMA_MISMATCH' },
  );
  assert.deepEqual(
    await Array.fromAsync(renamedBound.scan().useSnapshot(oldSnapshot)
      .withOptions({ useSnapshotSchema: false }).select(['key'])),
    [{ key: 1n }],
  );
});

test('cleans a stale append when a bound field changes', async (t) => {
  const table = await create(t);
  const bound = bindTable(table, contract);
  const renamed = await table.updateSchema((edit) =>
    edit.renameColumn('id', 'key'));
  const before = (await readdir(table.directory, { recursive: true })).sort();
  await assert.rejects(bound.append([{ id: 1n }], {
    format: 'avro', retries: 1,
  }), { icebergCode: 'SCHEMA_MISMATCH' });
  const after = (await readdir(table.directory, { recursive: true })).sort();
  assert.deepEqual(after.filter((path) => !path.startsWith('data')),
    before.filter((path) => !path.startsWith('data')));
  assert.equal((await LocalTable.open(table.directory)).metadataLocation,
    renamed.metadataLocation);
});

test('rejects a dropped and re-added field with the same name', async (t) => {
  const table = await create(t);
  const bound = bindTable(table, contract);
  const dropped = await table.updateSchema((edit) =>
    edit.deleteColumn('detail'));
  await dropped.updateSchema((edit) =>
    edit.addColumn('detail', schema.fields[1].type));
  await assert.rejects(bound.refresh(), { icebergCode: 'SCHEMA_MISMATCH' });
});

test('catalog capabilities are discoverable independently', () => {
  const catalog = {
    registerTable() {}, unregisterTable() {},
    registerView() {}, renameView() {},
    transaction() {},
  };
  for (const check of [isRegisterableCatalog, isUnregisterableCatalog,
    isRegisterableViewCatalog, isRenamableViewCatalog,
    isTransactionalCatalog]) {
    assert.equal(check(catalog), true);
    assert.equal(check({}), false);
  }
});

test('guarded appends use the observed branch while ordinary appends retry',
  async (t) => {
    const empty = bindTable(await create(t), contract);
    const first = await empty.appendIfHeadUnchanged([{ id: 1n }]);
    const conflict = { icebergCode: 'COMMIT_CONFLICT' };
    await assert.rejects(empty.appendIfHeadUnchanged([{ id: 2n }]), conflict);
    const fork = await first.table.setRef(
      'review', first.table.currentSnapshot()['snapshot-id'],
    );
    const observed = bindTable(fork, contract);
    const main = await observed.append([{ id: 2n }]);
    const options = { branch: 'review', retries: 1 };
    const review = await observed.appendIfHeadUnchanged([{ id: 3n }], options);
    await assert.rejects(
      observed.appendIfHeadUnchanged([{ id: 4n }], options), conflict,
    );
    await assert.rejects(
      observed.appendIfHeadUnchanged([{ id: 5n }]), conflict,
    );
    const updated = await observed.append([{ id: 6n }], options);
    const ids = async (table, ref) => (await Array.fromAsync(
      table.scan({ ref }).select(['id']), row => row.id,
    )).sort();
    assert.deepEqual(await ids(observed, 'review'), [1n]);
    assert.deepEqual(await ids(main, 'main'), [1n, 2n]);
    assert.deepEqual(await ids(review, 'review'), [1n, 3n]);
    assert.deepEqual(await ids(updated, 'review'), [1n, 3n, 6n]);
    assert.deepEqual(await ids(updated, 'main'), [1n, 2n]);
  });
