import assert from 'node:assert/strict';
import test from 'node:test';
import { fileReadTypeContext } from '../../dist/io/read/types.js';
import { onFileRowCount } from '../../dist/io/read/projection.js';
import { orcAttribute } from '../../dist/orc/constants.js';
import {
  reportFileLayout,
  resolveOrcProjection,
} from '../../dist/orc/read/projection.js';
import { OrcKind } from '../../dist/orc/schema.js';

const emptySchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [],
};

function node(kind, options = {}) {
  const {
    attrs = {},
    children = [],
    fieldId,
    names = [],
    precision,
    scale,
  } = options;
  return {
    kind,
    attrs: new Map(Object.entries(attrs)),
    children,
    names,
    ...(fieldId !== undefined && { fieldId }),
    ...(precision !== undefined && { precision }),
    ...(scale !== undefined && { scale }),
  };
}

function tail(types, options = {}) {
  return {
    types,
    rowCount: 7n,
    stripes: [{ offset: 12 }, { offset: 88 }],
    diskSizes: types.map((_, index) => BigInt(index + 1)),
    ...options,
  };
}

function schema(fields) {
  return { ...emptySchema, fields };
}

test('maps struct, list, and map aliases and reports indexed file layout', () => {
  const types = [
    node(OrcKind.Struct, {
      children: [1, 2, 3, 8],
      names: ['record', 'items', 'lookup', 'identity'],
    }),
    node(OrcKind.Struct, { children: [4], names: ['value'] }),
    node(OrcKind.List, { children: [5] }),
    node(OrcKind.Map, { children: [6, 7] }),
    node(OrcKind.Int),
    node(OrcKind.String),
    node(OrcKind.String),
    node(OrcKind.Long),
    node(OrcKind.Boolean),
  ];
  const file = tail(types);
  resolveOrcProjection(file, emptySchema, {
    nameMapping: [
      { names: ['missing'], 'field-id': 90 },
      {
        names: ['record'],
        'field-id': 10,
        fields: [{ names: ['absent', 'value'], 'field-id': 11 }],
      },
      {
        names: ['items'],
        'field-id': 20,
        fields: [{ names: ['element'], 'field-id': 21 }],
      },
      {
        names: ['lookup'],
        'field-id': 30,
        fields: [
          { names: ['key'], 'field-id': 31 },
          { names: ['value'], 'field-id': 32 },
        ],
      },
      { names: ['identity'], 'field-id': 40 },
    ],
    identity: new Map([[40, true]]),
  });
  assert.deepEqual(
    types.map(({ fieldId }) => fieldId),
    [undefined, 10, 20, 30, 11, 21, 31, 32, undefined],
  );

  const layout = [];
  reportFileLayout(file, {
    onFileLayout: (value) => layout.push(value),
  }, new Map([[1, 99n]]));
  assert.deepEqual([...layout[0].fieldIds], [10, 20, 30, 11, 21, 31, 32]);
  assert.equal(layout[0].columnSizes.get(10), 99n);
  assert.deepEqual(layout[0].splitOffsets, [12n, 88n]);
  reportFileLayout(file, {
    includeColumnSizes: false,
    onFileLayout: (value) => layout.push(value),
  });
  assert.equal('columnSizes' in layout[1], false);

  const variant = tail([
    node(OrcKind.Struct, {
      attrs: { [orcAttribute.structType]: 'VARIANT' },
      children: [1],
      names: ['value'],
    }),
    node(OrcKind.Long),
  ]);
  resolveOrcProjection(variant, emptySchema, {
    nameMapping: [{ names: ['value'], 'field-id': 50 }],
  });
  assert.equal(variant.types[1].fieldId, undefined);

  const preMapped = tail([
    node(OrcKind.Struct, { children: [1], names: ['id'] }),
    node(OrcKind.Long, { fieldId: 5 }),
  ]);
  resolveOrcProjection(preMapped, emptySchema, {
    nameMapping: [{ names: ['id'], 'field-id': 6 }],
  });
  assert.equal(preMapped.types[1].fieldId, 5);
});

test('resolves stored primitive types and validates stored schema callbacks', () => {
  const entries = [
    ['boolean', node(OrcKind.Boolean, {
      attrs: { [orcAttribute.required]: 'true' },
    }), 'boolean'],
    ['byte', node(OrcKind.Byte), 'int'],
    ['short', node(OrcKind.Short), 'int'],
    ['int', node(OrcKind.Int), 'int'],
    ['long', node(OrcKind.Long), 'long'],
    ['time', node(OrcKind.Long, {
      attrs: { [orcAttribute.longType]: 'TIME' },
    }), 'time'],
    ['float', node(OrcKind.Float), 'float'],
    ['double', node(OrcKind.Double), 'double'],
    ['date', node(OrcKind.Date), 'date'],
    ['char', node(OrcKind.Char), 'string'],
    ['varchar', node(OrcKind.Varchar), 'string'],
    ['string', node(OrcKind.String), 'string'],
    ['binary', node(OrcKind.Binary), 'binary'],
    ['binary-tag', node(OrcKind.Binary, {
      attrs: { [orcAttribute.binaryType]: 'BINARY' },
    }), 'binary'],
    ['uuid', node(OrcKind.Binary, {
      attrs: { [orcAttribute.binaryType]: 'UUID' },
    }), 'uuid'],
    ['geometry-tag', node(OrcKind.Binary, {
      attrs: { [orcAttribute.binaryType]: 'GEOMETRY' },
    }), 'geometry'],
    ['geography-tag', node(OrcKind.Binary, {
      attrs: { [orcAttribute.binaryType]: 'GEOGRAPHY' },
    }), 'geography'],
    ['fixed', node(OrcKind.Binary, {
      attrs: {
        [orcAttribute.binaryType]: 'FIXED',
        [orcAttribute.length]: '4',
      },
    }), 'fixed[4]'],
    ['decimal', node(OrcKind.Decimal, { precision: 9, scale: 2 }),
      'decimal(9,2)'],
    ['timestamp', node(OrcKind.Timestamp), 'timestamp'],
    ['timestamp-micros', node(OrcKind.Timestamp, {
      attrs: { [orcAttribute.timestampUnit]: 'MICROS' },
    }), 'timestamp'],
    ['timestamp-nanos', node(OrcKind.Timestamp, {
      attrs: { [orcAttribute.timestampUnit]: 'NANOS' },
    }), 'timestamp_ns'],
    ['timestamptz', node(OrcKind.TimestampInstant), 'timestamptz'],
    ['timestamptz-nanos', node(OrcKind.TimestampInstant, {
      attrs: { [orcAttribute.timestampUnit]: 'NANOS' },
    }), 'timestamptz_ns'],
    ['geometry', node(OrcKind.Geometry), 'geometry'],
    ['geography', node(OrcKind.Geography), 'geography'],
    ['unknown-long', node(OrcKind.Long, {
      attrs: { [orcAttribute.longType]: 'DATE' },
    }), undefined],
    ['unknown-binary', node(OrcKind.Binary, {
      attrs: { [orcAttribute.binaryType]: 'CUSTOM' },
    }), undefined],
    ['bad-fixed', node(OrcKind.Binary, {
      attrs: {
        [orcAttribute.binaryType]: 'FIXED',
        [orcAttribute.length]: 'invalid',
      },
    }), undefined],
    ['missing-decimal', node(OrcKind.Decimal, { scale: 0 }), undefined],
    ['bad-decimal', node(OrcKind.Decimal, {
      precision: Number.NaN,
      scale: 0,
    }),
      undefined],
    ['invalid-decimal', node(OrcKind.Decimal, {
      precision: 39,
      scale: 0,
    }), undefined],
    ['bad-timestamp', node(OrcKind.Timestamp, {
      attrs: { [orcAttribute.timestampUnit]: 'SECONDS' },
    }), undefined],
    ['list', node(OrcKind.List, { children: [32] }), undefined],
    ['map', node(OrcKind.Map, { children: [33, 34] }), undefined],
    ['struct', node(OrcKind.Struct), undefined],
  ];
  const types = [
    node(OrcKind.Struct, {
      children: entries.map((_, index) => index + 1),
      names: entries.map(([name]) => name),
    }),
    ...entries.map(([, value], index) => ({ ...value, fieldId: index + 1 })),
  ];
  const file = tail(types);
  let rowCount;
  const resolved = resolveOrcProjection(file, emptySchema, {
    [onFileRowCount]: (value) => { rowCount = value; },
    validateStoredFieldIds: (ids) => {
      assert.deepEqual([...ids], entries.map((_, index) => index + 1));
    },
    validateStoredSchema: (hasField, childIds, isRequired) => {
      assert.equal(hasField([]), true);
      assert.equal(hasField([1]), true);
      assert.equal(hasField([999]), false);
      assert.deepEqual(childIds([]), entries.map((_, index) => index + 1));
      assert.deepEqual(childIds([1]), []);
      assert.deepEqual(childIds([999]), []);
      assert.equal(isRequired([1]), true);
      assert.equal(isRequired([2]), false);
      assert.equal(isRequired([999]), false);
    },
    resolveSchema: (storedType, storedPath) => {
      for (const [index, [name, , expected]] of entries.entries()) {
        const id = index + 1;
        if (expected === undefined) {
          const errorCode = name === 'invalid-decimal'
            ? 'INVALID_METADATA'
            : 'UNSUPPORTED_FEATURE';
          assert.throws(storedType.bind(null, [id]), {
            icebergCode: errorCode,
          });
          if (errorCode === 'INVALID_METADATA') {
            assert.throws(() => storedPath(id), { icebergCode: errorCode });
          } else {
            assert.equal(storedPath(id), undefined);
          }
        } else {
          assert.equal(storedType([id]), expected, name);
          assert.equal(storedPath(id)?.at(-1)?.id, id, name);
        }
      }
      assert.equal(storedType([999]), undefined);
      assert.equal(storedPath(999), undefined);
      return null;
    },
  });
  assert.equal(rowCount, 7n);
  assert.equal(resolved.schema, null);
  const missingId = tail([
    node(OrcKind.Struct, { children: [1], names: ['missing'] }),
    node(OrcKind.Long),
  ]);
  assert.throws(() => resolveOrcProjection(missingId, emptySchema, {
    validateStoredSchema: (_hasField, childIds) => childIds([]),
  }), { icebergCode: 'CORRUPT_DATA' });

  const unnamed = tail([
    node(OrcKind.Struct, { children: [1, 2], names: ['missing-id'] }),
    node(OrcKind.Long),
    node(OrcKind.Int, { fieldId: 10 }),
  ]);
  resolveOrcProjection(unnamed, emptySchema, {
    resolveSchema: (_storedType, storedPath) => {
      assert.equal(storedPath(10), undefined);
      return null;
    },
  });

  const duplicate = tail([
    node(OrcKind.Struct, { children: [1, 2], names: ['first', 'second'] }),
    node(OrcKind.Int, { fieldId: 10 }),
    node(OrcKind.Int, { fieldId: 10 }),
  ]);
  resolveOrcProjection(duplicate, emptySchema, {
    resolveSchema: (_storedType, storedPath) => {
      assert.throws(() => storedPath(10), { icebergCode: 'CORRUPT_DATA' });
      return null;
    },
  });
});

test('validates nested, variant, file, UUID, and negative-scale fields', () => {
  const types = [
    node(OrcKind.Struct, {
      children: [1, 3, 5, 8, 9, 10, 11],
      names: [
        'record', 'items', 'lookup', 'uuid', 'amount', 'unknown', 'geometry',
      ],
    }),
    node(OrcKind.Struct, {
      fieldId: 1,
      children: [2],
      names: ['value'],
    }),
    node(OrcKind.Long, { fieldId: 2 }),
    node(OrcKind.List, { fieldId: 3, children: [4] }),
    node(OrcKind.String, { fieldId: 4 }),
    node(OrcKind.Map, { fieldId: 5, children: [6, 7] }),
    node(OrcKind.String, { fieldId: 6 }),
    node(OrcKind.Long, { fieldId: 7 }),
    node(OrcKind.Binary, { fieldId: 8 }),
    node(OrcKind.Decimal, { fieldId: 9, precision: 10, scale: 0 }),
    node(OrcKind.Long, { fieldId: 10 }),
    node(OrcKind.Geometry, { fieldId: 11 }),
  ];
  const requested = schema([
    {
      id: 1,
      name: 'record',
      required: true,
      type: { type: 'struct', fields: [
        { id: 2, name: 'value', type: 'long', required: true },
      ] },
    },
    {
      id: 3,
      name: 'items',
      required: false,
      type: {
        type: 'list',
        'element-id': 4,
        'element-required': false,
        element: 'string',
      },
    },
    {
      id: 5,
      name: 'lookup',
      required: false,
      type: {
        type: 'map',
        'key-id': 6,
        key: 'string',
        'value-id': 7,
        'value-required': false,
        value: 'long',
      },
    },
    { id: 8, name: 'uuid', type: 'uuid', required: false },
    { id: 9, name: 'amount', type: 'decimal(12,-2)', required: false },
    { id: 10, name: 'unknown', type: 'unknown', required: false },
    { id: 99, name: 'missing', type: 'long', required: false },
    { id: 11, name: 'geometry', type: 'geometry', required: false },
  ]);
  const projection = {
    [fileReadTypeContext]: { path: 'memory://table.orc', version: 4 },
    orcUnmaskedFieldIds: new Set([8]),
  };
  const resolved = resolveOrcProjection(tail(types), requested, projection);
  assert.equal(resolved.schema, requested);
  assert.equal(resolved.needed.get(8), true);
  assert.equal(resolved.needed.has(10), false);

  const validationTypes = tail([
    node(OrcKind.Struct, {
      children: [1, 2],
      names: ['requested', 'validated'],
    }),
    node(OrcKind.Long, { fieldId: 1 }),
    node(OrcKind.String, { fieldId: 2 }),
  ]);
  const resolvedSchema = schema([
    { id: 1, name: 'requested', type: 'long', required: false },
  ]);
  const validationSchema = schema([
    { id: 2, name: 'validated', type: 'string', required: false },
  ]);
  assert.equal(resolveOrcProjection(validationTypes, resolvedSchema, {
    validationSchema,
    resolveSchema: () => resolvedSchema,
  }).schema, resolvedSchema);

  const variantTail = tail([
    node(OrcKind.Struct, { children: [1], names: ['variant'] }),
    node(OrcKind.Struct, {
      fieldId: 20,
      attrs: { [orcAttribute.structType]: 'VARIANT' },
      children: [2, 3],
      names: ['metadata', 'value'],
    }),
    node(OrcKind.Binary),
    node(OrcKind.Binary),
  ]);
  const variantSchema = schema([
    { id: 20, name: 'variant', type: 'variant', required: false },
  ]);
  const variant = resolveOrcProjection(variantTail, variantSchema, {
    orcUnmaskedFieldIds: new Set([20]),
  });
  assert.deepEqual([...variant.needed], [[1, true], [2, true], [3, true]]);
  const maskedVariant = resolveOrcProjection(variantTail, variantSchema, {
    validateStoredFieldIds: (ids) => assert.deepEqual([...ids], [20]),
  });
  assert.deepEqual(
    [...maskedVariant.needed],
    [[1, false], [2, false], [3, false]],
  );

  const missingListElement = tail([
    node(OrcKind.Struct, { children: [1], names: ['items'] }),
    node(OrcKind.List, { fieldId: 3 }),
  ]);
  assert.doesNotThrow(() => resolveOrcProjection(missingListElement, schema([
    {
      id: 3,
      name: 'items',
      type: {
        type: 'list',
        'element-id': 4,
        'element-required': false,
        element: 'string',
      },
      required: false,
    },
  ]), {}));

  const mismatchedMapValue = tail([
    node(OrcKind.Struct, { children: [1], names: ['lookup'] }),
    node(OrcKind.Map, { fieldId: 5, children: [2, 3] }),
    node(OrcKind.String, { fieldId: 6 }),
    node(OrcKind.Long, { fieldId: 70 }),
  ]);
  assert.doesNotThrow(() => resolveOrcProjection(mismatchedMapValue, schema([
    {
      id: 5,
      name: 'lookup',
      type: {
        type: 'map',
        'key-id': 6,
        key: 'string',
        'value-id': 7,
        'value-required': false,
        value: 'long',
      },
      required: false,
    },
  ]), {}));

  const unsupportedBinary = tail([
    node(OrcKind.Struct, { children: [1], names: ['uuid'] }),
    node(OrcKind.Binary, {
      fieldId: 8,
      attrs: { [orcAttribute.binaryType]: 'CUSTOM' },
    }),
  ]);
  assert.throws(() => resolveOrcProjection(unsupportedBinary, schema([
    { id: 8, name: 'uuid', type: 'uuid', required: false },
  ]), {}), { icebergCode: 'INVALID_ARGUMENT' });

  const nonDecimalTarget = tail([
    node(OrcKind.Struct, { children: [1], names: ['amount'] }),
    node(OrcKind.Decimal, { fieldId: 9, precision: 10, scale: 0 }),
  ]);
  assert.throws(() => resolveOrcProjection(nonDecimalTarget, schema([
    {
      id: 9,
      name: 'amount',
      type: { type: 'struct', fields: [] },
      required: false,
    },
  ]), {}), { icebergCode: 'INVALID_ARGUMENT' });

  const fileFields = [
    node(OrcKind.Struct, { children: [1], names: ['file'] }),
    node(OrcKind.Struct, {
      fieldId: 1,
      attrs: { [orcAttribute.structType]: 'FILE' },
      children: [2, 3, 4, 5, 6, 7],
      names: ['uri', 'offset', 'size', 'content_type', 'checksum', 'inline'],
    }),
    node(OrcKind.String, { fieldId: 2 }),
    node(OrcKind.Long, { fieldId: 3 }),
    node(OrcKind.Long, { fieldId: 4 }),
    node(OrcKind.String, { fieldId: 5 }),
    node(OrcKind.String, { fieldId: 6 }),
    node(OrcKind.Binary, { fieldId: 7 }),
  ];
  assert.doesNotThrow(() => resolveOrcProjection(tail(fileFields), schema([
    { id: 1, name: 'file', type: 'file', required: false },
  ]), {}));
  const invalidFileFields = [
    node(OrcKind.Struct, { children: [1], names: ['file'] }),
    node(OrcKind.Struct, {
      fieldId: 1,
      attrs: { [orcAttribute.structType]: 'FILE' },
      children: [2],
      names: ['uri'],
    }),
    node(OrcKind.String, { fieldId: 100 }),
  ];
  assert.throws(() => resolveOrcProjection(
    tail(invalidFileFields),
    schema([{ id: 1, name: 'file', type: 'file', required: false }]),
    {},
  ), { icebergCode: 'CORRUPT_DATA' });
});
