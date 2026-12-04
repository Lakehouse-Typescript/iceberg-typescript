import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { access, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Pool } from 'pg';
import { CommitConflictError } from '../../dist/entrypoints/table.js';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from '../../dist/entrypoints/sql.js';

const connectionString = process.env.ICEBERG_POSTGRES_TEST_URL;
const struct = (...fields) => ({ type: 'struct', fields });
const field = (id, name, type, required = false) => ({
  id,
  name,
  type,
  required,
});
const schema = (...fields) => ({ 'schema-id': 0, ...struct(...fields) });
const namespace = ['replace'];
const id = { namespace, name: 'rows' };
const originalSchema = schema(
  field(1, 'id', 'long', true),
  field(2, 'details', struct(field(3, 'score', 'int'))),
  field(4, 'old', 'string'),
);
const replacementSchema = {
  ...schema(
    field(50, 'id', 'long', true),
    field(51, 'details', struct(field(52, 'score', 'string'))),
    field(53, 'state', 'string'),
  ),
  'identifier-field-ids': [50],
};
const part = (source, name, transform = 'identity') => ({
  'source-id': source,
  'field-id': 1000,
  name,
  transform,
});
const order = (source) => ({
  'order-id': 1,
  fields: [
    {
      'source-id': source,
      transform: 'identity',
      direction: 'asc',
      'null-order': 'nulls-first',
    },
  ],
});
const read = (table, options) => Array.fromAsync(table.scan(options));
const fileMissing = (location) =>
  assert.rejects(access(new URL(location)), { code: 'ENOENT' });

async function catalogs(t, backend) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-table-replace-'));
  const warehouse = join(root, 'warehouse');
  if (backend === 'SQLite') {
    const first = await SQLiteCatalog.open(join(root, 'catalog.db'), {
      warehouse,
    });
    const second = await SQLiteCatalog.open(join(root, 'catalog.db'), {
      warehouse,
    });
    t.after(async () => {
      first.close();
      second.close();
      await rm(root, { recursive: true, force: true });
    });
    return { first, second, root, warehouse };
  }
  const admin = new Pool({ connectionString });
  const name = 'replace_' + randomUUID().replaceAll('-', '');
  await admin.query('CREATE SCHEMA ' + name);
  const db = new Pool({ connectionString, options: '-c search_path=' + name });
  t.after(async () => {
    await db.end();
    try {
      await admin.query('DROP SCHEMA ' + name + ' CASCADE');
    } finally {
      await admin.end();
      await rm(root, { recursive: true, force: true });
    }
  });
  const first = await PostgreSQLCatalog.open(db, { warehouse });
  const second = await PostgreSQLCatalog.open(db, { warehouse });
  return { first, second, root, warehouse };
}

for (const backend of ['SQLite', 'PostgreSQL']) {
  const skip = backend === 'PostgreSQL' && !connectionString;

  test(
    backend + ' replacement preserves history, branches, and lineage',
    { skip },
    async (t) => {
      const { first, second, warehouse } = await catalogs(t, backend);
      const options = {
        formatVersion: 3,
        partitionSpec: {
          'spec-id': 0,
          fields: [part(1, 'bucket', 'bucket[4]')],
        },
        sortOrder: order(1),
        properties: { owner: 'data', stage: 'old' },
      };
      let old = await first.createTable(id, originalSchema, options);
      const oldRow = { id: 7n, details: { score: 3 }, old: 'retained' };
      old = await old.append([oldRow], { format: 'avro' });
      const oldId = old.metadata['current-snapshot-id'];
      old = await old.setRef('before', oldId, 'tag');
      old = await old.setRef('audit', oldId, 'branch', {
        minSnapshotsToKeep: 2,
      });
      const nextRow = { id: 9n, details: { score: 'okay' }, state: 'new' };
      const location = join(warehouse, ...namespace, 'replacement');
      let times = 0;
      let draft;
      const next = await first.replaceTransaction(
        id,
        replacementSchema,
        async (tx) => {
          times++;
          draft = tx;
          assert.deepEqual(await read(tx.table), []);
          assert.deepEqual(await read(tx.table, { ref: 'before' }), [oldRow]);
          assert.deepEqual(await read(await second.loadTable(id)), [oldRow]);
          await tx.table.append([nextRow], { format: 'avro' });
          assert.deepEqual(await read(tx.table), [nextRow]);
          assert.equal(
            (await second.loadTable(id)).metadataLocation,
            old.metadataLocation,
          );
        },
        {
          location,
          partitionSpec: {
            'spec-id': 99,
            fields: [part(50, 'bucket', 'bucket[04]')],
          },
          sortOrder: order(50),
          properties: { stage: 'new' },
        },
      );

      assert.equal(times, 1);
      assert.throws(() => draft.table, /transaction is closed/);
      assert.equal(next.metadataVersion, old.metadataVersion + 1);
      assert.equal(next.directory, location);
      assert.equal(next.metadata['table-uuid'], old.metadata['table-uuid']);
      assert.equal(
        next.metadata['metadata-log'].at(-1)['metadata-file'],
        old.metadataLocation,
      );
      assert.equal(next.metadata['snapshot-log'][0]['snapshot-id'], oldId);
      assert.equal(next.metadata['snapshot-log'].length, 2);
      assert.deepEqual(next.metadata.refs.before, old.metadata.refs.before);
      assert.deepEqual(next.metadata.refs.audit, old.metadata.refs.audit);
      assert.equal(
        next.metadata['last-sequence-number'],
        old.metadata['last-sequence-number'] + 1n,
      );
      assert.equal(
        next.metadata['next-row-id'],
        old.metadata['next-row-id'] + 1n,
      );
      assert.equal(
        next.metadata.snapshots.at(-1)['parent-snapshot-id'],
        undefined,
      );
      assert.equal(
        next.metadata.snapshots.at(-1)['first-row-id'],
        old.metadata['next-row-id'],
      );
      assert.deepEqual(next.metadata.properties, {
        owner: 'data',
        stage: 'new',
      });
      assert.equal(next.metadata['default-spec-id'], 0);
      assert.equal(next.metadata['last-partition-id'], 1000);
      assert.equal(next.metadata['default-sort-order-id'], 1);
      assert.deepEqual(next.schema['identifier-field-ids'], [1]);
      assert.deepEqual(
        next.schema.fields.map((item) => item.id),
        [1, 2, 6],
      );
      assert.equal(next.schema.fields[1].type.fields[0].id, 5);
      assert.equal(next.metadata['last-column-id'], 6);
      assert.deepEqual(
        await read(next, { snapshotId: oldId, columns: ['id', '_row_id'] }),
        [{ id: 7n, _row_id: 0n }],
      );
      assert.deepEqual(await read(next, { ref: 'audit' }), [
        { id: 7n, details: { score: null }, state: null },
      ]);
      assert.deepEqual(await read(await second.loadTable(id)), [nextRow]);

      const addsRequired = {
        ...replacementSchema,
        fields: [
          ...replacementSchema.fields,
          field(54, 'blocked', 'int', true),
        ],
      };
      await assert.rejects(
        first.replaceTransaction(id, addsRequired, () =>
          assert.fail('called with invalid branch schema'),
        ),
        /New required field blocked needs an initial default/,
      );
      assert.equal(
        (await second.loadTable(id)).metadataLocation,
        next.metadataLocation,
      );
      const required = {
        ...addsRequired,
        fields: [
          ...replacementSchema.fields,
          {
            ...field(54, 'blocked', 'int', true),
            'initial-default': 11,
            'write-default': 11,
          },
        ],
      };
      await first.replaceTransaction(id, required, async (tx) => {
        assert.deepEqual(
          await read(tx.table, { ref: 'audit', columns: ['blocked'] }),
          [{ blocked: 11 }],
        );
      });
    },
  );

  test(
    backend +
      (' creates or replaces atomically and discards abandoned ' +
        'transaction files'),
    { skip },
    async (t) => {
      const { first, second } = await catalogs(t, backend);
      const simple = schema(field(1, 'id', 'long', true));
      await assert.rejects(
        first.replaceTransaction(id, simple, () =>
          assert.fail('called for a missing table'),
        ),
        /No such /,
      );

      let preview;
      let unpublished;
      await assert.rejects(
        first.createOrReplaceTransaction(id, simple, async (tx) => {
          assert.equal(await second.tableExists(id), false);
          preview = tx.table.metadataLocation;
          await tx.table.append([{ id: 99n }], { format: 'avro' });
          unpublished = (await tx.table.planFiles())[0].file.path;
          throw new Error('callback stopped');
        }),
        /callback stopped/,
      );
      await fileMissing(preview);
      await fileMissing(unpublished);
      assert.equal(await second.tableExists(id), false);

      let attempts = 0;
      await assert.rejects(
        first.createOrReplaceTransaction(id, simple, async (tx) => {
          attempts++;
          preview = tx.table.metadataLocation;
          await tx.table.append([{ id: 9n }], { format: 'avro' });
          unpublished = (await tx.table.planFiles())[0].file.path;
          await (
            await second.createTable(id, simple)
          ).append([{ id: 1n }], { format: 'avro' });
        }),
        CommitConflictError,
      );
      assert.equal(attempts, 1);
      await fileMissing(preview);
      await fileMissing(unpublished);
      const existing = await second.loadTable(id);
      assert.deepEqual(await read(existing), [{ id: 1n }]);

      await assert.rejects(
        first.replaceTransaction(id, simple, async (tx) => {
          attempts++;
          await tx.table.append([{ id: 8n }], { format: 'avro' });
          unpublished = (await tx.table.planFiles())[0].file.path;
          await existing.updateProperties({ concurrent: 'preserved' });
        }),
        CommitConflictError,
      );
      assert.equal(attempts, 2);
      await fileMissing(unpublished);
      const current = await second.loadTable(id);
      assert.equal(current.metadata.properties.concurrent, 'preserved');
      assert.deepEqual(await read(current), [{ id: 1n }]);

      const createdId = { namespace, name: 'new' };
      const created = await first.createOrReplaceTransaction(
        createdId,
        simple,
        async (tx) => {
          preview = tx.table.metadataLocation;
          assert.equal(await second.tableExists(createdId), false);
          await tx.table.append([{ id: 4n }], { format: 'avro' });
        },
      );
      await fileMissing(preview);
      assert.equal(created.metadataVersion, 0);
      assert.deepEqual(created.metadata['metadata-log'], []);
      assert.deepEqual(await read(await second.loadTable(createdId)), [
        { id: 4n },
      ]);

      const cleared = await first.createOrReplaceTransaction(
        createdId,
        simple,
        () => {},
        { properties: { 'format-version': '3' } },
      );
      assert.equal(cleared.metadataVersion, 1);
      assert.equal(cleared.metadata['format-version'], 3);
      assert.equal(cleared.metadata.properties['format-version'], undefined);
      assert.deepEqual(await read(cleared), []);
      assert.deepEqual(
        await read(cleared, {
          snapshotId: created.metadata['current-snapshot-id'],
        }),
        [{ id: 4n }],
      );

      const emptyId = { namespace, name: 'empty' };
      await first.createOrReplaceTransaction(emptyId, simple, () => {});
      const empty = await first.replaceTransaction(
        emptyId,
        schema(field(5, 'new_required', 'int', true)),
        async (tx) => {
          await tx.table.append([{ new_required: 42 }], { format: 'avro' });
        },
      );
      assert.deepEqual(await read(empty), [{ new_required: 42 }]);
    },
  );
}

test(
  'v1 replacement keeps partition slots and older snapshot schema without a main head',
  async (t) => {
    const { first, second } = await catalogs(t, 'SQLite');
    const partitionSpec = { 'spec-id': 0, fields: [part(4, 'key')] };
    let old = await first.createTable(id, originalSchema, {
      formatVersion: 1,
      partitionSpec,
    });
    const firstRow = { id: 1n, old: 'retained', details: null };
    old = await old.append([firstRow], { format: 'avro' });
    const required = schema(
      field(20, 'id', 'long', true),
      field(21, 'new', 'string', true),
    );
    await assert.rejects(
      first.replaceTransaction(id, required, () =>
        assert.fail('called with invalid historical schema'),
      ),
      /New required field new needs an initial default/,
    );
    const current = schema(
      field(20, 'id', 'long', true),
      field(21, 'new', 'string'),
    );
    const replacement = await first.replaceTransaction(id, current, () => {}, {
      partitionSpec: { 'spec-id': 0, fields: [part(21, 'key')] },
    });
    assert.equal(replacement.metadata['format-version'], 1);
    assert.equal(replacement.metadata['current-snapshot-id'], -1n);
    assert.deepEqual(replacement.metadata['partition-spec'], [
      { ...part(4, 'key_1000'), transform: 'void' },
      { ...part(5, 'key'), 'field-id': 1001 },
    ]);
    assert.deepEqual(
      replacement.metadata.schema.fields.map((item) => item.id),
      [1, 5],
    );
    assert.deepEqual(
      await read(replacement, {
        snapshotId: old.metadata['current-snapshot-id'],
      }),
      [firstRow],
    );
    assert.deepEqual(await read(await second.loadTable(id)), []);
    const latest = await replacement.append([{ id: 2n, new: 'current' }], {
      format: 'avro',
    });
    assert.deepEqual(await read(latest), [{ id: 2n, new: 'current' }]);
  },
);
