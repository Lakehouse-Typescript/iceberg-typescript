import assert from 'node:assert/strict';
import { test } from 'node:test';
import { bindReadRestrictions } from
  '../../dist/catalog/rest/restrictions.js';

const field = (id, name, type, required = false) => ({
  id, name, type, required,
});
const action = (id, name) => ({ 'field-id': id, action: name });

test('builds fixed masks for primitive and collection types', () => {
  const schema = {
    'schema-id': 0,
    type: 'struct',
    fields: [
      field(1, 'items', {
        type: 'list', 'element-id': 2, 'element-required': false,
        element: 'int',
      }),
      field(3, 'lookup', {
        type: 'map', 'key-id': 4, key: 'string', 'value-id': 5,
        'value-required': false, value: 'long',
      }),
      field(6, 'integer', 'int'),
      field(7, 'wide', 'long'),
      field(8, 'boolean', 'boolean'),
      field(9, 'date', 'date'),
      field(10, 'time', 'time'),
      field(11, 'timestamp', 'timestamptz_ns'),
      field(12, 'binary', 'binary'),
      field(13, 'fixed', 'fixed[3]'),
      field(14, 'decimal', 'decimal(9, 2)'),
      field(15, 'uuid', 'uuid'),
      field(16, 'nested', {
        type: 'struct',
        fields: [
          field(17, 'items', {
            type: 'list', 'element-id': 18, 'element-required': true,
            element: 'string',
          }),
          field(19, 'lookup', {
            type: 'map', 'key-id': 20, key: 'string', 'value-id': 21,
            'value-required': true, value: 'int',
          }),
          field(22, 'child', {
            type: 'struct', fields: [field(23, 'enabled', 'boolean', true)],
          }),
        ],
      }),
    ],
  };
  const projections = schema.fields.map(({ id }) =>
    action(id, 'mask-to-fixed-value'),
  );
  const restrictions = bindReadRestrictions(schema, {
    'required-column-projections': projections,
  });
  const row = Object.fromEntries(
    schema.fields.map(({ name }) => [name, null]),
  );
  const masked = restrictions.project(row);

  assert.deepEqual(masked.items, []);
  assert.deepEqual(masked.lookup, new Map());
  assert.equal(masked.integer, 0);
  assert.equal(masked.wide, 0n);
  assert.equal(masked.boolean, false);
  assert.equal(masked.date, 0);
  assert.equal(masked.time, 0n);
  assert.equal(masked.timestamp, 0n);
  assert.deepEqual(masked.binary, new Uint8Array(0));
  assert.deepEqual(masked.fixed, new Uint8Array(3));
  assert.equal(masked.decimal, '0.00');
  assert.equal(masked.uuid, '00000000-0000-0000-0000-000000000000');
  assert.deepEqual(masked.nested, {
    items: [], lookup: new Map(), child: { enabled: false },
  });
  assert.equal(restrictions.accepts({}), true);
  assert.deepEqual([...restrictions.fieldIds], []);
});

test('preserves null nested values and rejects malformed projection values', () => {
  const schema = {
    'schema-id': 0,
    type: 'struct',
    fields: [
      field(1, 'items', {
        type: 'list', 'element-id': 2, 'element-required': false,
        element: 'string',
      }),
      field(3, 'lookup', {
        type: 'map', 'key-id': 4, key: 'string', 'value-id': 5,
        'value-required': false, value: 'int',
      }),
      field(6, 'nested', {
        type: 'struct', fields: [
          field(7, 'secret', 'string'),
          field(8, 'public', 'string'),
        ],
      }),
    ],
  };
  const restrictions = bindReadRestrictions(schema, {
    'required-column-projections': [
      action(2, 'mask-to-fixed-value'),
      action(5, 'replace-with-null'),
      action(7, 'show-first-4'),
    ],
  });

  assert.deepEqual(restrictions.project({
    items: null, lookup: null, nested: null,
  }), { items: null, lookup: null, nested: null });
  assert.equal(restrictions.project({
    items: [], lookup: new Map(),
    nested: { secret: 'hidden', public: 'visible' },
  }).nested.public, 'visible');
  assert.throws(
    () => restrictions.project({ items: 'bad', lookup: new Map(), nested: {} }),
    /masked list/,
  );
  assert.throws(
    () => restrictions.project({ items: [], lookup: {}, nested: {} }),
    /Expected map for masked field/,
  );
  assert.throws(
    () => restrictions.project({ items: [], lookup: new Map(), nested: [] }),
    /masked struct/,
  );
});

test('rejects masks incompatible with a field type', () => {
  const schema = (type) => ({
    'schema-id': 0,
    type: 'struct',
    fields: [field(1, 'value', type)],
  });
  for (const [type, actionName] of [
    ['int', 'show-first-4'],
    ['time', 'truncate-to-month'],
    ['boolean', 'sha-256-global'],
    ['unknown', 'mask-to-fixed-value'],
    [{ type: 'struct', fields: [] }, 'show-first-4'],
  ]) {
    assert.throws(
      () => bindReadRestrictions(schema(type), {
        'required-column-projections': [action(1, actionName)],
      }),
      /Cannot apply server-defined read restrictions/,
    );
  }
  assert.throws(
    () => bindReadRestrictions(schema('string'), { other: true }),
    (error) => error.cause?.message === 'Unknown read restriction',
  );
});

test('hashes binary and integer values and preserves null mask inputs', () => {
  const schema = {
    'schema-id': 0,
    type: 'struct',
    fields: [
      field(1, 'text', 'string'),
      field(2, 'integer', 'int'),
      field(3, 'binary', 'binary'),
      field(4, 'date', 'date'),
      field(5, 'timestamp', 'timestamp'),
      field(6, 'masked', 'string'),
    ],
  };
  const restrictions = bindReadRestrictions(schema, {
    'required-column-projections': [
      action(1, 'sha-256-global'),
      action(2, 'sha-256-global'),
      action(3, 'sha-256-global'),
      action(4, 'truncate-to-year'),
      action(5, 'truncate-to-month'),
      action(6, 'show-first-4'),
    ],
  });
  const nullValues = restrictions.project({
    text: null,
    integer: null,
    binary: null,
    date: null,
    timestamp: null,
    masked: null,
  });

  assert.deepEqual(nullValues, {
    text: null,
    integer: null,
    binary: null,
    date: null,
    timestamp: null,
    masked: null,
  });
  const values = restrictions.project({
    text: 'value',
    integer: 12,
    binary: Uint8Array.of(1, 2),
    date: '2004-05-17',
    timestamp: '2020-02-03T04:05:06',
    masked: 'name',
  });
  assert.match(values.text, /^[0-9a-f]{64}$/);
  assert.equal(typeof values.integer, 'number');
  assert.ok(Buffer.isBuffer(values.binary));
  assert.equal(typeof values.date, 'number');
  assert.equal(typeof values.timestamp, 'bigint');
  assert.equal(values.masked, 'name');
});
