import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { MAX_USER_FIELD_ID } from '../../dist/metadata/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { SchemaUpdate } from '../../dist/schema-update/index.js';
import {
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';

const struct = (...fields) => ({ type: 'struct', fields });
const field = (id, name, type = 'string', required = false) => ({
  id,
  name,
  type,
  required,
});
const schema = {
  'schema-id': 0,
  ...struct(
    field(1, 'id', 'long', true),
    field(2, 'detail', struct(field(3, 'name'))),
    field(4, 'items', {
      type: 'list',
      'element-id': 5,
      'element-required': true,
      element: struct(field(6, 'label')),
    }),
    field(7, 'lookup', {
      type: 'map',
      'key-id': 8,
      key: 'string',
      'value-id': 9,
      'value-required': true,
      value: struct(field(10, 'label')),
    }),
  ),
};

async function create(t, formatVersion = 3) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-schema-edit-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return LocalTable.create(root, schema, { formatVersion });
}

test('schema editor applies direct nested edits and validates edge cases', () => {
  const update = new SchemaUpdate(schema, 10, 3);
  update.caseSensitive(false)
    .renameColumn('detail', 'DETAIL')
    .addColumn('age', 'int', {
      parent: 'detail', required: true, defaultValue: 7,
    })
    .updateColumn('DETAIL.age', 'long')
    .makeColumnOptional('DETAIL.age')
    .makeColumnOptional('items.element')
    .makeColumnOptional('lookup.value')
    .updateColumnDoc('DETAIL.age', 'Age in years')
    .updateColumnDoc('DETAIL.age', null)
    .updateColumnDefault('DETAIL.age', 8)
    .updateColumnDefault('DETAIL.age', null)
    .setIdentifierFields(['ID'])
    .setIdentifierFields([])
    .moveFirst('lookup')
    .moveAfter('id', 'items');
  const proposal = update.proposal();
  assert.deepEqual(proposal.fields.map(({ name }) => name), [
    'lookup', 'DETAIL', 'items', 'id',
  ]);
  assert.equal(proposal.fields[1].type.fields.at(-1).type, 'long');
  assert.equal(proposal.fields[1].type.fields.at(-1).required, false);
  assert.equal(proposal.fields[1].type.fields.at(-1).doc, undefined);
  assert.equal(proposal.fields[1].type.fields.at(-1)['write-default'],
    undefined);
  assert.equal(proposal['identifier-field-ids'], undefined);
  assert.equal(proposal.fields[2].type['element-required'], false);
  assert.equal(proposal.fields[0].type['value-required'], false);
  assert.equal(proposal.fields[3].type, 'long');

  assert.throws(
    () => new SchemaUpdate(schema, 10, 3).addColumn('bad', 'int', {
      parent: 'id',
    }),
    /must identify a struct/,
  );
  assert.throws(
    () => new SchemaUpdate(schema, 10, 3).updateColumnDefault('id', undefined),
    /Pass a default value or null/,
  );
  assert.throws(
    () => new SchemaUpdate(schema, 10, 3).updateColumn('id', 'string'),
    /Cannot promote column/,
  );
  assert.throws(
    () => new SchemaUpdate(schema, 10, 3).updateColumn('lookup.key', 'long'),
    /Cannot edit map keys/,
  );
  assert.throws(
    () => new SchemaUpdate(schema, 10, 3).moveBefore('id', 'id'),
    /Choose two distinct columns/,
  );
  assert.throws(
    () => new SchemaUpdate(schema, 10, 3).caseSensitive(false)
      .addColumn('ID', 'int'),
    /duplicate/,
  );

  const duplicateNames = {
    ...schema,
    fields: [...schema.fields, field(11, 'DETAIL')],
  };
  assert.throws(
    () => new SchemaUpdate(duplicateNames, 11, 3)
      .caseSensitive(false).proposal(),
    /Ambiguous case-insensitive column/,
  );
});

test('deletion protects identifier fields nested in structs and collections', () => {
  const nested = struct(
    field(11, 'unrelated', 'int'),
    field(12, 'nested', 'long'),
  );
  const cases = [
    [nested, [12]],
    [{
      type: 'list',
      'element-id': 13,
      'element-required': false,
      element: 'long',
    }, [13]],
    [{
      type: 'list',
      'element-id': 14,
      'element-required': false,
      element: nested,
    }, [12]],
    [{
      type: 'map',
      'key-id': 15,
      key: 'string',
      'value-id': 16,
      'value-required': false,
      value: 'long',
    }, [15]],
    [{
      type: 'map',
      'key-id': 17,
      key: 'string',
      'value-id': 18,
      'value-required': false,
      value: 'long',
    }, [18]],
    [{
      type: 'map',
      'key-id': 19,
      key: 'string',
      'value-id': 20,
      'value-required': false,
      value: nested,
    }, [12]],
  ];

  for (const [type, identifiers] of cases) {
    const definition = {
      ...schema,
      fields: [field(30, 'group', type)],
      'identifier-field-ids': identifiers,
    };
    assert.throws(
      () => new SchemaUpdate(definition, 30, 3).deleteColumn('group'),
      { icebergCode: 'INVALID_OPERATION' },
    );
  }

  const safe = {
    ...schema,
    fields: [field(30, 'group', {
      type: 'list',
      'element-id': 31,
      'element-required': false,
      element: 'int',
    })],
    'identifier-field-ids': [99],
  };
  assert.deepEqual(
    new SchemaUpdate(safe, 31, 3).deleteColumn('group').proposal().fields,
    [],
  );
  assert.deepEqual(
    new SchemaUpdate(schema, 10, 3).deleteColumn('detail').proposal()
      .fields.map(({ name }) => name),
    ['id', 'items', 'lookup'],
  );
});

test('requires optional fields only after allowing incompatible edits', () => {
  const guarded = new SchemaUpdate(schema, 10, 3);
  assert.equal(guarded.allowsIncompatibleChanges(), false);
  assert.throws(
    () => guarded.requireColumn('detail.name'),
    { icebergCode: 'INVALID_OPERATION' },
  );

  const allowed = new SchemaUpdate(schema, 10, 3).allowIncompatibleChanges();
  assert.equal(allowed.allowsIncompatibleChanges(), true);
  assert.equal(
    allowed.requireColumn('detail.name').proposal()
      .fields[1].type.fields[0].required,
    true,
  );
  assert.throws(
    () => allowed.requireColumn('items.element'),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});

test('matches collection element names case insensitively and skips same types',
  () => {
    const list = {
      type: 'struct',
      'schema-id': 0,
      fields: [field(1, 'items', {
        type: 'list',
        'element-id': 2,
        'element-required': true,
        element: 'int',
      })],
    };
    const changed = new SchemaUpdate(list, 2, 3)
      .caseSensitive(false)
      .updateColumn('ITEMS.ELEMENT', 'long')
      .proposal();
    assert.equal(changed.fields[0].type.element, 'long');
    assert.deepEqual(
      new SchemaUpdate(schema, 10, 3)
        .updateColumn('id', 'long')
        .proposal(),
      schema,
    );
  });

test('promotes nested list elements and map values without type qualifiers', () => {
  const collections = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      field(1, 'items', {
        type: 'list',
        'element-id': 2,
        'element-required': true,
        element: struct(field(3, 'count', 'int')),
      }),
      field(4, 'lookup', {
        type: 'map',
        'key-id': 5,
        key: 'string',
        'value-id': 6,
        'value-required': true,
        value: struct(field(7, 'count', 'int')),
      }),
    ],
  };
  const changed = new SchemaUpdate(collections, 7, 3)
    .updateColumn('items.count', 'long')
    .updateColumn('lookup.count', 'long')
    .proposal();

  assert.equal(changed.fields[0].type.element.fields[0].type, 'long');
  assert.equal(changed.fields[1].type.value.fields[0].type, 'long');
});

test('rejects new columns after exhausting user field IDs', () => {
  assert.throws(
    () => new SchemaUpdate(schema, MAX_USER_FIELD_ID, 3)
      .addColumn('unavailable', 'int'),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
});

test('schema union handles unknown types and preserves map keys', () => {
  const unknownSchema = {
    ...struct(field(1, 'id', 'int'), field(2, 'future', 'unknown')),
    'schema-id': 0,
  };
  const incoming = {
    ...unknownSchema,
    fields: [
      field(1, 'id', 'int'),
      field(2, 'future', struct(field(90, 'nested', 'long'))),
    ],
  };
  const union = new SchemaUpdate(unknownSchema, 2, 3)
    .unionByNameWith(incoming).proposal();
  assert.deepEqual(union.fields[1].type, struct(field(3, 'nested', 'long')));

  const alreadyKnown = {
    ...unknownSchema,
    fields: [field(1, 'id', 'int'), field(2, 'future', 'long')],
  };
  assert.equal(new SchemaUpdate(alreadyKnown, 2, 3)
    .unionByNameWith(unknownSchema).proposal().fields[1].type, 'long');

  const map = {
    type: 'struct',
    'schema-id': 0,
    fields: [field(1, 'lookup', {
      type: 'map',
      'key-id': 2,
      key: 'int',
      'value-id': 3,
      value: 'long',
      'value-required': false,
    })],
  };
  const changedKey = {
    ...map,
    fields: [{
      ...map.fields[0],
      type: { ...map.fields[0].type, key: 'long' },
    }],
  };
  assert.throws(
    () => new SchemaUpdate(map, 3, 3).unionByNameWith(changedKey),
    /Cannot change a map key/,
  );
});

test('case-insensitive unions reject ambiguous input before changing the schema', () => {
  const both = [field(20, 'id', 'int', true), field(21, 'ID', 'long')];
  const ambiguous = { icebergCode: 'INVALID_ARGUMENT', message: /Ambiguous/ };
  const update = new SchemaUpdate(schema, 10, 3).caseSensitive(false);
  for (const fields of [
    both,
    both.toReversed(),
    [field(11, 'items', {
      ...schema.fields[2].type,
      element: struct(field(12, 'label'), field(13, 'LABEL')),
    })],
  ]) {
    assert.throws(() => update.unionByNameWith({ ...schema, fields }),
      ambiguous);
    assert.deepEqual(update.proposal(), schema);
  }
  const exact = new SchemaUpdate(schema, 10, 3)
    .unionByNameWith({ ...schema, fields: both }).proposal();
  assert.deepEqual(exact.fields.at(-1), field(11, 'ID', 'long'));
  assert.throws(() => new SchemaUpdate(exact, 11, 3).caseSensitive(false)
    .unionByNameWith(schema), ambiguous);
});

test('case-insensitive unions remap collection defaults to the retained field IDs', async (t) => {
  const incoming = {
    'schema-id': 1,
    ...struct(
      {
        ...field(21, 'ITEMS', {
          ...schema.fields[2].type,
          'element-id': 22,
          element: struct(field(23, 'extra'), field(24, 'LABEL')),
        }),
        'write-default': [{ 23: 'first', 24: 'second' }],
      },
      {
        ...field(25, 'LOOKUP', {
          ...schema.fields[3].type,
          'key-id': 26,
          'value-id': 27,
          value: struct(field(28, 'Label')),
        }),
        'write-default': { keys: ['key'], values: [{ 28: 'value' }] },
      },
    ),
  };
  let table = await create(t);
  table = await table.append([{ id: 1n }]);
  table = await table.updateSchema((edit) =>
    edit.caseSensitive(false).unionByNameWith(incoming));
  assert.deepEqual(table.schema.fields[2]['write-default'], [
    { 6: 'second', 11: 'first' },
  ]);
  assert.deepEqual(table.schema.fields[3]['write-default'], {
    keys: ['key'], values: [{ 10: 'value' }],
  });
  table = await table.append([{ id: 2n }]);
  const rows = await Array.fromAsync(table.scan());
  assert.deepEqual(rows.sort((a, b) => Number(a.id - b.id)), [
    { id: 1n, detail: null, items: null, lookup: null },
    {
      id: 2n,
      detail: null,
      items: [{ label: 'second', extra: 'first' }],
      lookup: new Map([['key', { label: 'value' }]]),
    },
  ]);
});

test('v2 promotes list elements and map values with stable IDs', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-collection-promotion-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const items = field(2, 'items', {
    type: 'list', 'element-id': 3, element: 'int', 'element-required': true,
  });
  const attrs = field(4, 'attrs', {
    type: 'map', 'key-id': 5, key: 'string', 'value-id': 6, value: 'int',
    'value-required': true,
  });
  const definition = { ...schema, fields: [schema.fields[0], items, attrs] };
  let table = await LocalTable.create(root, definition, { formatVersion: 2 });
  table = await table.append([
    { id: 1n, items: [7], attrs: new Map([['a', 8]]) },
  ]);
  const before = table.metadata['current-snapshot-id'];
  table = await table.updateSchema((edit) => edit
    .updateColumn('items.element', 'long')
    .updateColumn(['attrs', 'value'], 'long')
    .makeColumnOptional('items.element')
    .makeColumnOptional('attrs.value'));
  assert.deepEqual(table.schema.fields.slice(1), [
    { ...items, type: { ...items.type, element: 'long',
      'element-required': false } },
    { ...attrs, type: { ...attrs.type, value: 'long',
      'value-required': false } },
  ]);
  assert.equal(table.metadata['current-snapshot-id'], before);
  const added = { id: 2n, items: [null], attrs: new Map([['b', null]]) };
  table = await table.append([added]);
  const rows = await Array.fromAsync(table.scan());
  assert.deepEqual(rows.sort((a, b) => Number(a.id - b.id)), [
    { id: 1n, items: [7n], attrs: new Map([['a', 8n]]) }, added,
  ]);
  await assert.rejects(table.updateSchema((edit) =>
    edit.updateColumn('attrs.key', 'long')), /Cannot edit map keys/);
});

test('updates and clears a nested write default across table opens', async (t) => {
  let table = await create(t);
  table = await table.append([{ id: 1n, detail: { name: 'existing' } }]);
  table = await table.updateSchema((edit) =>
    edit.addColumn('region', 'string', {
      parent: 'detail', defaultValue: 'old',
    }),
  );
  table = await table.updateSchema((edit) =>
    edit.updateColumnDefault(['detail', 'region'], 'new'),
  );
  table = await table.append([{ id: 2n, detail: {} }]);
  table = await table.updateSchema((edit) =>
    edit.updateColumnDefault('detail.region', null),
  );
  table = await table.append([{ id: 3n, detail: {} }]);
  const reopened = await table.refresh();
  const region = reopened.schema.fields[1].type.fields[1];
  assert.equal(region['initial-default'], 'old');
  assert.equal(region['write-default'], undefined);
  const rows = await Array.fromAsync(
    reopened.scan({ columns: ['id', 'detail'] }),
  );
  assert.deepEqual(rows.sort((a, b) => Number(a.id - b.id)), [
    { id: 1n, detail: { name: 'existing', region: 'old' } },
    { id: 2n, detail: { name: null, region: 'new' } },
    { id: 3n, detail: { name: null, region: null } },
  ]);
});

test(
  'edits nested columns in one commit while keeping historical file fields and defaults',
  async (t) => {
    let table = await create(t);
    table = await table.append([
      {
        id: 1n,
        detail: { name: 'old' },
        items: [{ label: 'item' }],
        lookup: new Map([['key', { label: 'value' }]]),
      },
    ]);
    const before = table;
    table = await table.updateSchema((edit) =>
      edit
        .addColumn('quantity', 'int', {
          parent: 'detail',
          required: true,
          defaultValue: 9,
          doc: 'Units',
        })
        .renameColumn(['detail', 'name'], 'original.name')
        .moveAfter(['detail', 'original.name'], 'detail.quantity')
        .renameColumn('items.element.label', 'item_label')
        .addColumn('flag', 'boolean', { parent: 'lookup' })
        .addColumn(
          'extra',
          {
            type: 'list',
            'element-id': 18,
            'element-required': true,
            element: struct(field(20, 'note')),
          },
          { defaultValue: [{ 20: 'generated' }] },
        ),
    );
    assert.equal(table.metadataVersion, before.metadataVersion + 1);
    assert.equal(
      table.metadata['current-snapshot-id'],
      before.metadata['current-snapshot-id'],
    );
    const [, detail, items, lookup, extra] = table.schema.fields;
    assert.deepEqual(detail.type.fields, [
      {
        ...field(11, 'quantity', 'int', true),
        doc: 'Units',
        'initial-default': 9,
        'write-default': 9,
      },
      field(3, 'original.name'),
    ]);
    assert.deepEqual(items.type.element.fields, [field(6, 'item_label')]);
    assert.deepEqual(lookup.type.value.fields, [
      field(10, 'label'),
      field(12, 'flag', 'boolean'),
    ]);
    assert.equal(extra.id, 13);
    assert.equal(extra.type['element-id'], 14);
    assert.equal(extra.type.element.fields[0].id, 15);
    assert.deepEqual(extra['initial-default'], [{ 15: 'generated' }]);
    const [
      {
        detail: readDetail,
        items: readItems,
        lookup: readLookup,
        extra: readExtra,
      },
    ] = await Array.fromAsync(table.scan());
    assert.deepEqual(readDetail, { quantity: 9, 'original.name': 'old' });
    assert.deepEqual(readItems, [{ item_label: 'item' }]);
    assert.deepEqual(
      readLookup,
      new Map([['key', { label: 'value', flag: null }]]),
    );
    assert.deepEqual(readExtra, [{ note: 'generated' }]);
  },
);

test('v3 and v4 schema evolution reads omitted optional defaults as null',
  async (t) => {
    for (const version of [3, 4]) {
      await t.test(`format v${version}`, async (t) => {
        let table = await create(t, version);
        table = await table.append([
          { id: 1n, detail: { name: 'before' } },
        ]);
        table = await table.updateSchema((edit) => edit
          .addColumn('root_flag', 'boolean')
          .addColumn('nested_flag', 'boolean', {
            parent: 'detail',
            defaultValue: null,
          }));

        const checkOmittedDefaults = (field) => {
          assert.equal(Object.hasOwn(field, 'initial-default'), false);
          assert.equal(Object.hasOwn(field, 'write-default'), false);
        };
        checkOmittedDefaults(table.schema.fields.at(-1));
        checkOmittedDefaults(table.schema.fields[1].type.fields.at(-1));

        table = await table.refresh();
        checkOmittedDefaults(table.schema.fields.at(-1));
        checkOmittedDefaults(table.schema.fields[1].type.fields.at(-1));
        table = await table.append([
          { id: 2n, detail: { name: 'after' } },
        ]);
        const rows = await Array.fromAsync(
          table.scan({ columns: ['id', 'root_flag', 'detail'] }),
        );
        assert.deepEqual(rows.sort((a, b) => Number(a.id - b.id)), [
          {
            id: 1n,
            root_flag: null,
            detail: { name: 'before', nested_flag: null },
          },
          {
            id: 2n,
            root_flag: null,
            detail: { name: 'after', nested_flag: null },
          },
        ]);
      });
    }
  },
);

test('v1 and v2 schema evolution keeps optional defaults out of metadata',
  async (t) => {
    for (const version of [1, 2]) {
      await t.test(`format v${version}`, async (t) => {
        let table = await create(t, version);
        table = await table.updateSchema((edit) =>
          edit.addColumn('root_flag', 'boolean', { defaultValue: null }),
        );
        table = await table.refresh();
        const field = table.schema.fields.at(-1);
        assert.equal(field['initial-default'], undefined);
        assert.equal(field['write-default'], undefined);
      });
    }
  },
);

test('rejects invalid edits atomically and preserves the no-op editor', async (
  t) => {
  const table = await create(t, 2);
  assert.equal(
    await table.updateSchema((edit) =>
      edit.renameColumn('id', 'id').moveAfter('detail', 'id'),
    ),
    table,
  );
  await assert.rejects(
    table.updateSchema((edit) =>
      edit.addColumn('scratch', 'string').renameColumn('detail', 'id'),
    ),
    /duplicate/,
  );
  await assert.rejects(
    table.updateSchema((edit) => edit.moveAfter('detail.name', 'items.label')),
    /same struct/,
  );
  await assert.rejects(
    table.updateSchema((edit) =>
      edit.addColumn('key', 'int', { parent: 'lookup.key' }),
    ),
    /map keys/,
  );
  await assert.rejects(
    table.updateSchema((edit) =>
      edit.addColumn('defaulted', 'string', { defaultValue: 'requires v3' }),
    ),
    /version 3/,
  );
  await assert.rejects(
    table.updateSchema(async (edit) => edit.addColumn('async', 'int')),
    /must complete synchronously/,
  );
  assert.equal((await table.refresh()).metadataVersion, table.metadataVersion);
});

test(
  'unions nested schemas by name, choosing compatible types and retaining existing IDs',
  async (t) => {
    let table = await create(t);
    table = await table.append([
      {
        id: 1n,
        detail: { name: 'history' },
        items: [{ label: 'item' }],
        lookup: new Map([['key', { label: 'value' }]]),
      },
    ]);
    const incoming = {
      'schema-id': 42,
      ...struct(
        field(100, 'incoming_only', 'int', true),
        { ...field(101, 'id', 'int'), doc: 'The identifier' },
        field(
          102,
          'detail',
          struct(field(103, 'extra', 'long', true), field(104, 'name')),
        ),
        field(105, 'items', {
          type: 'list',
          'element-id': 106,
          'element-required': false,
          element: struct(field(107, 'extra', 'boolean', true)),
        }),
        field(108, 'lookup', {
          type: 'map',
          'key-id': 109,
          key: 'string',
          'value-id': 110,
          'value-required': false,
          value: struct(field(111, 'extra', 'string', true)),
        }),
      ),
    };
    const before = table;
    table = await table.updateSchema((edit) => edit.unionByNameWith(incoming));
    const [id, detail, items, lookup, incomingOnly] = table.schema.fields;
    assert.equal(table.metadataVersion, before.metadataVersion + 1);
    assert.deepEqual(id, { ...field(1, 'id', 'long'), doc: 'The identifier' });
    assert.deepEqual(detail.type.fields, [
      field(3, 'name'),
      field(11, 'extra', 'long'),
    ]);
    assert.deepEqual(items.type, {
      ...schema.fields[2].type,
      'element-required': false,
      element: struct(field(6, 'label'), field(12, 'extra', 'boolean')),
    });
    assert.deepEqual(lookup.type, {
      ...schema.fields[3].type,
      'value-required': false,
      value: struct(field(10, 'label'), field(13, 'extra')),
    });
    assert.deepEqual(incomingOnly, field(14, 'incoming_only', 'int'));
    assert.deepEqual(await Array.fromAsync(table.scan()), [
      {
        id: 1n,
        detail: { name: 'history', extra: null },
        items: [{ label: 'item', extra: null }],
        lookup: new Map([['key', { label: 'value', extra: null }]]),
        incoming_only: null,
      },
    ]);
    assert.equal(
      await table.updateSchema((edit) => edit.unionByNameWith(incoming)),
      table,
    );

    const invalid = { ...incoming, fields: [field(101, 'id', 'string')] };
    await assert.rejects(
      table.updateSchema((edit) => edit.unionByNameWith(invalid)),
      /incompatible types/,
    );
    assert.equal(
      (await table.refresh()).metadataVersion,
      table.metadataVersion,
    );
  },
);

test(
  'preserves historical defaults when a union widens a type and supplies a new write default',
  async (t) => {
    let table = await create(t);
    table = await table.append([{ id: 1n }]);
    table = await table.updateSchema((edit) =>
      edit.addColumn('day', 'date', {
        required: true,
        defaultValue: '1970-01-02',
      }),
    );
    const incoming = {
      'schema-id': 40,
      ...struct({
        ...field(23, 'day', 'timestamp', true),
        'write-default': '1970-01-03T00:00:00',
      }),
    };
    table = await table.updateSchema((edit) => edit.unionByNameWith(incoming));
    const day = table.schema.fields.at(-1);
    assert.equal(day.id, 11);
    assert.equal(day.type, 'timestamp');
    assert.equal(day['initial-default'], '1970-01-02T00:00:00');
    assert.equal(day['write-default'], '1970-01-03T00:00:00');
    table = await table.append([{ id: 2n }]);
    const rows = await Array.fromAsync(table.scan({ columns: ['id', 'day'] }));
    assert.deepEqual(
      rows.sort((a, b) => Number(a.id - b.id)),
      [
        { id: 1n, day: 86_400_000_000n },
        { id: 2n, day: 172_800_000_000n },
      ],
    );
  },
);

test(
  'widens float defaults for historical rows and future writes in a union',
  async (t) => {
    const listOf = (element, id) => ({
      type: 'list',
      'element-id': id,
      'element-required': true,
      element,
    });
    let table = await create(t);
    table = await table.append([{ id: 1n }]);
    table = await table.updateSchema((edit) =>
      edit.addColumn('ratio', 'float', { defaultValue: 0.1 })
        .addColumn('ratios', listOf('float', 100), {
          defaultValue: [0.2, -0],
        }));
    table = await table.updateSchema((edit) => edit.unionByNameWith({
      'schema-id': 40,
      ...struct(
        field(100, 'ratio', 'double'),
        field(101, 'ratios', listOf('double', 102)),
      ),
    }));

    const defaults = {
      ratio: Math.fround(0.1),
      ratios: [Math.fround(0.2), -0],
    };
    for (const { name, ...field } of table.schema.fields.slice(-2)) {
      assert.deepEqual(field['initial-default'], defaults[name]);
      assert.deepEqual(field['write-default'], defaults[name]);
    }
    table = await table.append([{ id: 2n }]);
    const rows = await Array.fromAsync(
      table.scan({ columns: ['id', 'ratio', 'ratios'] }),
    );
    assert.deepEqual(rows.sort((a, b) => Number(a.id - b.id)), [
      { id: 1n, ...defaults },
      { id: 2n, ...defaults },
    ]);
  },
);

test(
  'preserves equivalent decimal defaults during local and REST schema evolution',
  async (t) => {
    const defaults = (definition, value) => ({
      ...definition,
      'initial-default': value,
      'write-default': value,
    });
    const shape = (type, name, amount, list, map) => ({
      ...schema,
      fields: [
        ...schema.fields,
        defaults(field(11, name, type, true), amount),
        defaults(
          field(12, 'amounts', {
            type: 'list',
            'element-id': 13,
            'element-required': false,
            element: type,
          }),
          [list, null],
        ),
        defaults(
          field(14, 'amount_map', {
            type: 'map',
            'key-id': 15,
            key: 'int',
            'value-id': 16,
            'value-required': true,
            value: type,
          }),
          { keys: [1], values: [map] },
        ),
      ],
    });
    for (const mode of ['local', 'rest']) {
      await t.test(mode, async (t) => {
        let table = await create(t);
        table = await table.append([{ id: 1n }], { format: 'avro' });
        const narrow = 'decimal(5, 2)';
        const wide = 'decimal(12, 2)';
        table = await table.updateSchema(
          shape(narrow, 'cost', '1.20', '0.00', '-99.99'),
        );
        const id = { namespace: ['test'], name: 'decimal_defaults' };
        let posts = 0;
        const catalog =
          mode === 'rest'
            ? await RestCatalog.connect('http://catalog.invalid', {
                async fetch(url, request) {
                  if (url.pathname === '/v1/config') {
                    return new Response('{}');
                  }
                  if (request.method === 'POST') {
                    posts++;
                    const { updates } = parseIcebergJson(request.body);
                    assert.deepEqual(
                      updates.map((update) => update.action),
                      ['add-schema', 'set-current-schema'],
                    );
                    assert.equal(
                      updates[0].schema.fields.at(-3)['initial-default'],
                      '1.20',
                    );
                    table = await table.updateSchema(updates[0].schema);
                  }
                  return new Response(
                    stringifyIcebergJson({
                      metadata: table.metadata,
                      'metadata-location': table.metadataLocation,
                    }),
                  );
                },
              })
            : undefined;
        const update = async (proposal) => {
          if (catalog) {
            await catalog.updateSchema(id, proposal);
          } else {
            table = await table.updateSchema(proposal);
          }
        };

        await update(shape(narrow, 'amount', '01.20', '-0.00', '-099.99'));
        await assert.rejects(
          update(shape(wide, 'amount', '1.21', '0.00', '-99.99')),
          /Incompatible change for field amount /,
        );
        await assert.rejects(
          update(shape(wide, 'amount', '1.20', '0.01', '-99.99')),
          /Incompatible change for field amounts /,
        );
        await assert.rejects(
          update(shape(wide, 'amount', '1.20', '0.00', '-99.98')),
          /Incompatible change for field amount_map /,
        );
        await update(shape(wide, 'amount', '+1.20', '-0.00', '-099.99'));
        assert.equal(posts, catalog ? 2 : 0);
        const expected = {
          amount: '1.20',
          amounts: ['0.00', null],
          amount_map: new Map([[1, '-99.99']]),
        };
        table = await table.append([{ id: 2n }], { format: 'avro' });
        const rows = await Array.fromAsync(
          table.scan({ columns: ['id', 'amount', 'amounts', 'amount_map'] }),
        );
        assert.deepEqual(
          rows.sort((a, b) => Number(a.id - b.id)),
          [
            { id: 1n, ...expected },
            { id: 2n, ...expected },
          ],
        );
      });
    }
  },
);

test('uses the same atomic schema editor for REST metadata updates', async (
  t) => {
  let table = await create(t);
  let posts = 0;
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return new Response('{}');
      }
      if (request.method === 'POST') {
        posts++;
        const { requirements, updates } = parseIcebergJson(request.body);
        assert.ok(
          requirements.some(
            (requirement) => requirement.type === 'assert-current-schema-id',
          ),
        );
        assert.deepEqual(
          updates.map((update) => update.action),
          ['add-schema', 'set-current-schema'],
        );
        table = await table.updateSchema(updates[0].schema);
      }
      return new Response(
        stringifyIcebergJson({
          metadata: table.metadata,
          'metadata-location': table.metadataLocation,
        }),
      );
    },
  });
  const id = { namespace: ['test'], name: 'editor' };
  const result = await catalog.updateSchema(id, (edit) =>
    edit
      .renameColumn('detail.name', 'description')
      .addColumn('location', 'string', { parent: 'detail' })
      .moveAfter('detail.description', 'detail.location'),
  );
  assert.deepEqual(result.metadata.schemas.at(-1).fields[1].type.fields, [
    field(11, 'location'),
    field(3, 'description'),
  ]);
  assert.equal(posts, 1);
});
