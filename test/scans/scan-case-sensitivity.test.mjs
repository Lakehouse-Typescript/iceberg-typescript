import { scanArrow, scanArrowIPC } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { tableFromIPC } from 'apache-arrow';
import { LocalTable } from 'iceberg-typescript/table';

const field = (id, name, type, required = true) => ({
  id,
  name,
  type,
  required,
});
const int = field(1, 'ID', 'int');
const detail = field(2, 'Details', {
  type: 'struct',
  fields: [field(3, 'Score', 'int'), field(4, 'Zone', 'string')],
});
const dotted = field(5, 'Details.Score', 'int');
const projection = {
  caseSensitive: false,
  columns: ['id', ['DETAILS', 'score']],
};

async function local(t, fields, options = {}) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-case-sensitive-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return LocalTable.create(
    path,
    { type: 'struct', 'schema-id': 0, fields },
    options,
  );
}

test(
  'binds case-insensitive projection and filters across scans, plans, aggregates and appends',
  async (t) => {
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 1,
          'field-id': 1000,
          name: 'BucketID',
          transform: 'identity',
        },
      ],
    };
    let table = await local(t, [int, detail, dotted], { partitionSpec });
    const first = {
      ID: 1,
      Details: { Score: 7, Zone: 'West' },
      'Details.Score': 90,
    };
    table = await table.append([first]);
    table = await table.append([
      { ID: 2, Details: { Score: 8, Zone: 'East' }, 'Details.Score': 100 },
    ]);
    const where = { op: 'eq', column: 'iD', value: 1 };
    const options = { ...projection, where };
    const projected = { ID: 1, Details: { Score: 7 } };
    assert.deepEqual(await Array.fromAsync(table.scan(options)), [projected]);
    assert.deepEqual(await Array.fromAsync(table.scanRowBatches(options)), [
      [projected],
    ]);
    assert.deepEqual(await Array.fromAsync(table.scanColumns(options)), [
      { rowCount: 1, columns: { ID: [1], Details: [{ Score: 7 }] } },
    ]);
    const [arrow] = await Array.fromAsync(scanArrow(table, options));
    assert.deepEqual(
      arrow.schema.fields.map((field) => field.name),
      ['ID', 'Details'],
    );
    assert.equal(arrow.getChild('Details').getChild('Score').get(0), 7);
    const ipc = Buffer.concat(
      await Array.fromAsync(scanArrowIPC(table, options)),
    );
    assert.equal(tableFromIPC(ipc).getChild('ID').get(0), 1);
    assert.equal((await table.planFiles(options)).length, 1);
    assert.equal((await table.planTasks(options)).flat().length, 1);
    assert.equal(
      (await Array.fromAsync(table.iterateTaskGroups(options))).flat().length,
      1,
    );
    assert.equal(await table.countRows(options), 1n);
    assert.deepEqual(
      await table.aggregate(
        [{ op: 'max', column: ['DETAILS', 'score'] }],
        options,
      ),
      [7],
    );
    assert.equal((await table.planAppendFiles(options)).length, 1);
    assert.deepEqual(await Array.fromAsync(table.scanAppends(options)), [
      projected,
    ]);

    const nested = { type: 'reference', name: ['DETAILS', 'SCORE'] };
    const expression = {
      op: 'eq',
      left: {
        type: 'apply',
        function: 'if_else',
        arguments: [
          { op: 'eq', column: ['DETAILS', 'zone'], value: 'West' },
          nested,
          { type: 'literal', value: -1 },
        ],
      },
      right: { type: 'literal', value: 7 },
    };
    assert.deepEqual(
      await Array.fromAsync(table.scan({ ...projection, where: expression })),
      [projected],
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ ...options, columns: ['details.score'] }),
      ),
      [{ 'Details.Score': 90 }],
    );
    const metadataRows = await Array.fromAsync(
      table.scan({
        caseSensitive: false,
        columns: ['ID', ['_PARTITION', 'bucketid']],
        where: { op: 'eq', column: '_POS', value: 0n },
      }),
    );
    assert.deepEqual(
      metadataRows.sort((a, b) => a.ID - b.ID),
      [
        { ID: 1, _partition: { BucketID: 1 } },
        { ID: 2, _partition: { BucketID: 2 } },
      ],
    );
    await assert.rejects(
      Array.fromAsync(table.scan({ columns: ['id'] })),
      /Unknown column id/,
    );
    await assert.rejects(table.planFiles({ where }), /Unknown filter column/);
  },
);

test(
  'rejects case-folded ambiguity and leaves field-ID references unambiguous',
  async (t) => {
    let table = await local(t, [int, field(2, 'id', 'int')]);
    table = await table.append([{ ID: 7, id: 8 }]);
    assert.deepEqual(await Array.fromAsync(table.scan({ columns: ['id'] })), [
      { id: 8 },
    ]);
    const options = { caseSensitive: false };
    await assert.rejects(
      Array.fromAsync(table.scan({ ...options, columns: ['ID'] })),
      /Ambiguous case-insensitive column ID/,
    );
    await assert.rejects(
      table.planFiles({
        ...options,
        where: { op: 'eq', column: 'id', value: 8 },
      }),
      /Ambiguous case-insensitive column id/,
    );
    const where = {
      op: 'eq',
      left: { type: 'reference', id: 1 },
      right: { type: 'literal', value: 7 },
    };
    assert.deepEqual(await Array.fromAsync(table.scan({ ...options, where })), [
      { ID: 7, id: 8 },
    ]);
  },
);

for (const format of ['avro', 'parquet', 'orc']) {
  test(`projects list elements and map values in ${format}`, async (t) => {
    const items = field(2, 'Items', {
      type: 'list',
      'element-id': 3,
      'element-required': false,
      element: {
        type: 'struct',
        fields: [field(4, 'Code', 'int'), field(5, 'Label', 'string')],
      },
    });
    const attrs = field(6, 'Attrs', {
      type: 'map',
      key: 'string',
      value: {
        type: 'struct',
        fields: [field(9, 'Code', 'int'), field(10, 'Label', 'string')],
      },
      'key-id': 7,
      'value-id': 8,
      'value-required': false,
    });
    const original = {
      ID: 1,
      Items: [{ Code: 7, Label: 'first' }, null],
      Attrs: new Map([
        ['x', { Code: 8, Label: 'second' }],
        ['y', null],
      ]),
    };
    let table = await local(t, [int, items, attrs]);
    table = await table.append([original], { format });
    const options = {
      caseSensitive: false,
      columns: ['items.element.code', ['attrs', 'VALUE', 'label']],
    };
    const projected = {
      Items: [{ Code: 7 }, null],
      Attrs: new Map([
        ['x', { Label: 'second' }],
        ['y', null],
      ]),
    };
    assert.deepEqual(await Array.fromAsync(table.scan(options)), [projected]);
    assert.deepEqual(await Array.fromAsync(table.scanRowBatches(options)), [
      [projected],
    ]);
    assert.deepEqual(await Array.fromAsync(table.scanColumns(options)), [
      {
        rowCount: 1,
        columns: { Items: [projected.Items], Attrs: [projected.Attrs] },
      },
    ]);
    const [arrow] = await Array.fromAsync(scanArrow(table, options));
    assert.equal(arrow.getChild('Items').get(0).get(0).Code, 7);
    assert.equal(arrow.getChild('Attrs').get(0).x.Label, 'second');
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ ...options, filter: (row) => row.ID === 1 }),
      ),
      [projected],
    );
    assert.deepEqual(
      await Array.fromAsync(table.scan({ columns: ['Attrs.key'] })),
      [{ Attrs: original.Attrs }],
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ columns: ['Attrs.key', 'Attrs.value.Label'] }),
      ),
      [{ Attrs: projected.Attrs }],
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ columns: ['Items.element.Code', 'Items'] }),
      ),
      [{ Items: original.Items }],
    );
  });
}

test(
  'resolves changelog identifiers, filters, and projected names using the same case option',
  async (t) => {
    let table = await local(t, [int, field(2, 'Label', 'string')], {
      formatVersion: 2,
    });
    table = await table.append([{ ID: 1, Label: 'before' }]);
    const fromSnapshotExclusive = table.metadata['current-snapshot-id'];
    table = await table.updateWhere(
      { op: 'eq', column: 'ID', value: 1 },
      { Label: 'after' },
    );
    const [change] = await Array.fromAsync(
      table.scanChanges({
        caseSensitive: false,
        fromSnapshotExclusive,
        identifierColumns: ['id'],
        columns: ['label'],
        where: { op: 'eq', column: 'LABEL', value: 'after' },
      }),
    );
    assert.equal(change.type, 'UPDATE_AFTER');
    assert.deepEqual(change.row, { Label: 'after' });
  },
);
