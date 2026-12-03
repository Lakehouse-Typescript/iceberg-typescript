import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import test from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  createMetadata,
  parseMetadata,
  stringifyIcebergJson,
} from '../../dist/index.js';
import {
  upgradeTableMetadata,
  validateSchemaChange,
} from '../../dist/table-evolution/index.js';
import { wireMetadata } from '../../dist/metadata/schema/schema-json.js';
import {
  apply,
  check,
  constraint,
  equal,
  field,
  id,
  literal,
  local,
  reference,
  schema,
  struct,
} from './constraints-defaults-fixture.mjs';

const location = 'file:/warehouse/table';

const parse = (metadata) =>
  parseMetadata(stringifyIcebergJson(wireMetadata(metadata)));

test('binds nested write-default function types to schema field IDs', async (t) => {
  const list = {
    type: 'list', 'element-id': 4, 'element-required': true, element: 'int',
  };
  const tags = {
    type: 'map', key: 'string', value: list,
    'key-id': 5, 'value-id': 6, 'value-required': true,
  };
  const type = struct(field(3, 'tags', tags, true));
  const { table } = await local(t, schema(
    id, field(2, 'result', type, true, apply('default_value')),
  ));
  const returned = {
    type: 'struct', fields: [{ name: 'tags', type: {
      type: 'map', key: 'string', value: { type: 'list', element: 'int' },
    } }],
  };
  const options = (value) => ({
    writeDefaultFunctions: () => ({ type: returned, evaluate: () => value }),
  });
  const result = { tags: new Map([['a', [7, 8]]]) };
  const appended = await table.append([{ id: 1 }], options(result));
  assert.deepEqual(await Array.fromAsync(appended.scan()), [{ id: 1, result }]);
  await assert.rejects(appended.append([{ id: 2 }], options({
    tags: new Map([['a', [null]]]),
  })), /Null required function value/);
});

test('uses a typed list in a write-default expression', async (t) => {
  const list = {
    type: 'list',
    'element-id': 3,
    'element-required': false,
    element: 'long',
  };
  const choose = { catalog: 'iceberg_functions', identifier: ['if_else'] };
  const { table } = await local(
    t,
    schema(
      id,
      field(
        2,
        'numbers',
        list,
        false,
        apply(
          choose,
          equal(1, 1),
          literal([9007199254740993n, null], list),
          null,
        ),
      ),
    ),
  );
  const appended = await table.append([{ id: 1 }, { id: 2, numbers: [3n] }]);
  assert.deepEqual(await Array.fromAsync(appended.scan()), [
    { id: 1, numbers: [9007199254740993n, null] },
    { id: 2, numbers: [3n] },
  ]);
});

test(
  'validates v4 constraint field IDs, keys, and historical status assignments',
  () => {
    const definition = schema(
      id,
      field(2, 'nullable', struct(field(3, 'nested', 'int', true))),
      field(4, 'file', 'file'),
    );
    const metadata = createMetadata(location, definition, { formatVersion: 4 });
    const nameConstraint = check(equal(reference(1), 1));
    const withConstraints = (...constraints) => ({
      ...metadata,
      'last-constraint-id': 4,
      constraints,
    });
    const parsed = parse(
      withConstraints(
        nameConstraint,
        constraint('unique', { 'constraint-id': 2, 'field-ids': [3] }),
      ),
    );
    assert.deepEqual(parsed.constraints[0], nameConstraint);
    assert.doesNotThrow(() =>
      validateSchemaChange(parsed, {
        ...definition,
        'schema-id': 1,
        fields: [{ ...id, name: 'renamed' }, ...definition.fields.slice(1)],
      }),
    );
    assert.throws(
      () =>
        validateSchemaChange(parsed, {
          ...definition,
          'schema-id': 1,
          fields: definition.fields.slice(1),
        }),
      /field ID 1/,
    );
    assert.throws(
      () =>
        parse(
          withConstraints(check(equal({ type: 'reference', name: 'id' }, 1))),
        ),
      /expression properties/,
    );
    assert.throws(
      () => parse(withConstraints(check(equal(reference(1), literal(null))))),
      /null or NaN/,
    );
    assert.throws(
      () => parse(withConstraints(check(equal(reference(5), 1)))),
      /field ID 5/,
    );
    assert.throws(
      () =>
        parse(withConstraints(constraint('primary-key', { 'field-ids': [3] }))),
      /field for key constraint 3/,
    );
    assert.throws(
      () => parse(withConstraints(constraint('unique', { 'field-ids': [4] }))),
      /field for key constraint 4/,
    );
    assert.throws(
      () =>
        parse(
          withConstraints(nameConstraint, {
            ...nameConstraint,
            name: 'second',
          }),
        ),
      /duplicate constraint ID/,
    );
    const version3 = createMetadata(location, schema(id), { formatVersion: 3 });
    assert.throws(
      () => parse({ ...version3, constraints: [nameConstraint] }),
      /Constraints require Iceberg format version 4/,
    );
  },
);

test('migrates v3 identifier fields to a v4 unenforced primary key', () => {
  const definition = { ...schema(id), 'identifier-field-ids': [1] };
  const before = createMetadata(location, definition, { formatVersion: 3 });
  const after = parse(upgradeTableMetadata(before, 4));
  assert.deepEqual(before.schemas[0]['identifier-field-ids'], [1]);
  assert.equal(after.schemas[0]['identifier-field-ids'], undefined);
  assert.equal(after['last-constraint-id'], 1);
  assert.deepEqual(after.constraints[0]['field-ids'], [1]);
  assert.equal(after.constraints[0].enforced, false);
  assert.throws(
    () => createMetadata(location, definition, { formatVersion: 4 }),
    /must use primary-key/,
  );
  const raw = { ...after, schemas: [definition] };
  assert.equal(parse(raw).schemas[0]['identifier-field-ids'], undefined);
});

test(
  'authors v4 constraints with pinned metadata writes and stable rule IDs',
  async (t) => {
    const definition = schema(id, field(2, 'code'));
    const originalRule = {
      type: 'unique',
      name: 'unique_code',
      enforced: false,
      'field-ids': [1, 2],
    };
    const { table } = await local(t, definition, {
      constraints: [originalRule],
      properties: { 'commit.retry.num-retries': '3' },
    });
    assert.equal(table.metadata['last-constraint-id'], 1);
    assert.deepEqual(table.metadata.constraints[0], {
      ...originalRule,
      'constraint-id': 1,
      'timestamp-ms': BigInt(table.metadata['last-updated-ms']),
    });
    assert.throws(
      () =>
        createMetadata(location, definition, {
          formatVersion: 3,
          constraints: [originalRule],
        }),
      /require Iceberg format version 4/,
    );
    const written = await table.append([{ id: 10, code: 15 }]);
    const renamed = {
      ...originalRule,
      name: 'unique_key',
      enforced: true,
      'field-ids': [2, 1],
    };
    const same = await written.updateConstraints([
      { action: 'update', name: originalRule.name, constraint: renamed },
    ]);
    assert.equal(same.metadata.constraints[0]['constraint-id'], 1);
    assert.equal(same.metadata.constraints[0].name, renamed.name);
    assert.equal(same.metadata.constraints[0].enforced, true);
    assert.ok(
      same.metadata.constraints[0]['timestamp-ms'] >
        written.metadata.constraints[0]['timestamp-ms'],
    );
    assert.equal(
      await same.updateConstraints([
        { action: 'update', name: renamed.name, constraint: renamed },
      ]),
      same,
    );
    await assert.rejects(
      written.updateConstraints([
        { action: 'remove', name: originalRule.name },
      ]),
      { name: 'CommitConflictError' },
    );

    const changed = await same.updateConstraints([
      {
        action: 'update',
        name: renamed.name,
        constraint: { ...renamed, 'field-ids': [2] },
      },
    ]);
    assert.equal(changed.metadata.constraints[0]['constraint-id'], 2);
    assert.equal(changed.metadata['last-constraint-id'], 2);
    assert.deepEqual(changed.metadata.snapshots[0]['constraint-statuses'], {
      unvalidated: [1],
    });
    await assert.rejects(
      changed.append([{ id: 20, code: 15 }]),
      /Constraint unique_key would be violated/,
    );
    const removed = await changed.updateConstraints([
      { action: 'remove', name: renamed.name },
    ]);
    assert.equal(removed.metadata['last-constraint-id'], 2);
    assert.deepEqual(removed.metadata.constraints, []);
    const readded = await removed.updateConstraints([
      { action: 'add', constraint: renamed },
    ]);
    assert.equal(readded.metadata.constraints[0]['constraint-id'], 3);
  },
);

test(
  'writes unenforced statuses and recognizes historical IDs that have been removed',
  async (t) => {
    const { directory, table } = await local(t, schema(id));
    const metadata = {
      ...table.metadata,
      'last-constraint-id': 1,
      constraints: [check(equal(reference(1), 10))],
    };
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(wireMetadata(metadata)),
    );
    const current = await LocalTable.open(directory);
    const latest = await current.append([{ id: 20 }]);
    assert.deepEqual(latest.metadata.snapshots[0]['constraint-statuses'], {
      unvalidated: [1],
    });
    const raw = structuredClone(latest.metadata);
    raw.constraints = [];
    assert.deepEqual(parse(raw).snapshots[0]['constraint-statuses'], {
      unvalidated: [1],
    });
    raw.snapshots[0]['constraint-statuses'].invalid = [1];
    assert.throws(
      () => parse(raw),
      /Duplicate snapshot constraint status ID 1/,
    );
  },
);

test(
  'validates declared write-default result types and prohibits references',
  () => {
    const candidate = (value) =>
      schema(id, field(2, 'computed', 'long', true, value));
    const intDefault = literal(2, 'int');
    assert.throws(
      () =>
        createMetadata(location, candidate(intDefault), { formatVersion: 3 }),
      /require Iceberg format version 4/,
    );
    assert.deepEqual(
      parse(
        createMetadata(location, candidate(intDefault), { formatVersion: 4 }),
      ).schemas[0].fields[1]['write-default'],
      intDefault,
    );
    assert.throws(
      () =>
        createMetadata(location, candidate(literal('2', 'string')), {
          formatVersion: 4,
        }),
      /incompatible/,
    );
    assert.throws(
      () =>
        createMetadata(
          location,
          candidate(apply('example', apply('nested', reference(1)))),
          { formatVersion: 4 },
        ),
      /cannot reference fields/,
    );
    const initial = schema(id, {
      ...field(2, 'computed'),
      'initial-default': literal(2, 'int'),
    });
    assert.throws(
      () => createMetadata(location, initial, { formatVersion: 4 }),
      /initial-default must be a literal value/,
    );
  },
);

for (const format of ['avro', 'parquet']) {
  test(`evaluates missing v4 defaults before writing ${format
    } rows and partitions`, async (t) => {
    const time = apply({
      catalog: 'sql_functions',
      identifier: ['current_timestamp'],
    });
    const choose = apply(
      { catalog: 'iceberg_functions', identifier: ['if_else'] },
      equal(apply('custom', literal(7, 'int')), 10),
      literal(101, 'int'),
      literal(102, 'int'),
    );
    const definition = schema(
      id,
      field(2, 'computed', 'long', true, choose),
      field(3, 'event_time', 'timestamptz', true, time),
      field(
        4,
        'nested',
        struct(field(5, 'value', 'long', true, apply('ticker'))),
        false,
        {},
      ),
    );
    let { table, directory } = await local(t, definition, {
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'field-id': 1000,
            'source-id': 2,
            name: 'computed',
            transform: 'identity',
          },
        ],
      },
    });
    let evaluations = 0;
    const rows = [
      { id: 10 },
      { id: 11, computed: 103n, nested: null },
      { id: 12, nested: {} },
    ];
    table = await table.append(rows, {
      format,
      writeDefaultFunctions(reference, types) {
        if (reference === 'custom') {
          assert.deepEqual(types, ['int']);
          return { type: 'int', evaluate: (value) => value + 3 };
        }
        if (reference === 'ticker') {
          return { type: 'long', evaluate: () => BigInt(++evaluations) };
        }
      },
    });
    assert.deepEqual(rows, [
      { id: 10 },
      { id: 11, computed: 103n, nested: null },
      { id: 12, nested: {} },
    ]);
    const scanned = (
      await Array.fromAsync((await LocalTable.open(directory)).scan())
    ).sort((a, b) => a.id - b.id);
    assert.deepEqual(
      scanned.map(({ computed }) => computed),
      [101n, 103n, 101n],
    );
    assert.deepEqual(
      scanned.map(({ nested }) => nested),
      [{ value: 1n }, null, { value: 2n }],
    );
    assert.equal(new Set(scanned.map((row) => row.event_time)).size, 1);
    assert.equal(evaluations, 2);
    assert.deepEqual(table.schema.fields[1]['write-default'], choose);
    await assert.rejects(
      table.append([{ id: 13 }], { format }),
      /Unresolved write-default function/,
    );
    await assert.rejects(
      table.append([{ id: 13, computed: 100n }], {
        format,
        writeDefaultFunctions: () => ({ type: 'long', evaluate: () => null }),
      }),
      /Required field value/,
    );
  });
}
