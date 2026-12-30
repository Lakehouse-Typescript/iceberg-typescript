import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseIcebergJson, stringifyIcebergJson } from '../../../dist/index.js';
import {
  serializeIcebergPredicate,
} from '../../../dist/entrypoints/expressions.js';
import { bindPredicate } from '../../../dist/predicate/index.js';
import { parseRestPredicate } from '../../../dist/catalog/rest/expressions.js';
import { scanRequest } from '../../../dist/catalog/rest/scan/index.js';
import {
  apply,
  call,
  eq,
  field,
  literal,
  ref,
  schema,
} from '../expressions-fixture.mjs';

test('applies signed-zero filters locally for REST plans', () => {
  for (const value of [-0, 0]) {
    for (const where of [
      { op: 'eq', column: 'score', value },
      { op: 'eq', left: ref(6), right: literal(value, 'double') },
      { op: 'eq', left: ref(6), right: literal(value) },
    ]) {
      for (const predicateEncoding of ['legacy', 'current']) {
        const plan = scanRequest(schema, { 'snapshot-id': 1n }, {
          predicateEncoding, where, limit: 1,
        }, false);
        assert.equal(plan.filter, undefined);
        assert.equal(plan['min-rows-requested'], undefined);
      }
    }
    const residual = parseRestPredicate(schema, parseIcebergJson(
      stringifyIcebergJson(eq(ref(6), literal(value, 'double'))),
    ));
    const bound = bindPredicate(schema, residual, true);
    assert.equal(bound.evaluate({ score: value }), true);
    assert.equal(bound.evaluate({ score: -value }), false);
  }
  const where = {
    op: 'in', child: ref(6), values: [literal(-1e-50, 'float')],
  };
  const plan = scanRequest(schema, { 'snapshot-id': 1n }, {
    predicateEncoding: 'current', where,
  }, false);
  assert.equal(plan.filter, undefined);
});

test(
  'parses whole-number JSON tokens as typed float and double literals',
  () => {
  const floatBoundary = (1n << 54n) + (1n << 30n) + 1n;
  const cases = [
    { type: 'float', value: 0, expected: 0 },
    { type: 'double', value: 0, expected: 0 },
    {
      type: 'float',
      value: floatBoundary,
      expected: Number((1n << 54n) + (1n << 31n)),
    },
    {
      type: 'double',
      value: 9007199254740993n,
      expected: 9007199254740992,
    },
  ];
  for (const { type, value, expected } of cases) {
    const numericSchema = {
      ...schema,
      fields: schema.fields.map((item) =>
        item.id === 6 ? { ...item, type } : item),
    };
    const source = stringifyIcebergJson(
      eq(ref(6), literal(value, type)),
    );
    const wire = parseIcebergJson(source);
    const residual = parseRestPredicate(numericSchema, wire);
    const bound = bindPredicate(numericSchema, residual, true);
    assert.equal(bound.evaluate({ score: expected }), true);
  }
  },
);

test('keeps promoted int and float predicates local to REST scans', () => {
  const mixedSchema = {
    ...schema,
    fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'score', type: 'float', required: true },
    ],
  };
  for (const where of [
    { op: 'eq', left: ref(1), right: ref(2) },
    { op: 'in', child: ref(1), values: [literal(16777216, 'float')] },
    {
      op: 'eq',
      left: apply(
        'if_else',
        { op: 'eq', left: ref(1), right: literal(16777217, 'int') },
        ref(1),
        ref(2),
      ),
      right: literal(16777216, 'float'),
    },
  ]) {
    const plan = scanRequest(mixedSchema, { 'snapshot-id': 1n }, {
      predicateEncoding: 'current', where, limit: 1,
    }, false);
    assert.equal(plan.filter, undefined);
    assert.equal(plan['min-rows-requested'], undefined);
  }
});

test(
  'serializes all four function reference forms and typed single values',
  () => {
    const refs = [
      'score',
      ['analytics', 'score'],
      { identifier: ['analytics', 'score'] },
      { catalog: 'analytics-service', identifier: ['model', 'score'] },
    ];
    for (const functionRef of refs) {
      const predicate = {
        op: 'eq',
        left: call(functionRef, ref(1)),
        right: literal(5n),
      };
      assert.deepEqual(
        serializeIcebergPredicate(schema, predicate),
        eq(call(functionRef, ref(1)), literal(5n, 'long')),
      );
    }
    assert.deepEqual(
      serializeIcebergPredicate(schema, {
        op: 'eq',
        left: ref(4),
        right: literal(-1n, 'timestamp_ns'),
      }),
      eq(ref(4), literal('1969-12-31T23:59:59.999999999', 'timestamp_ns')),
    );
    assert.deepEqual(
      serializeIcebergPredicate(schema, {
        op: 'eq',
        left: call('value'),
        right: literal(Uint8Array.of(0, 255)),
      }),
      eq(call('value'), literal('00ff', 'binary')),
    );
    assert.throws(
      () =>
        serializeIcebergPredicate(schema, {
          op: 'eq',
          left: ref(1),
          right: literal(2n ** 63n),
        }),
      /64-bit/,
    );
    assert.throws(
      () =>
        serializeIcebergPredicate(schema, { op: 'is-null', child: call([]) }),
      /needs a name/,
    );
  },
);

test('round trips structured typed literals as function values', () => {
  const numbers = {
    type: 'list',
    'element-id': 4,
    'element-required': false,
    element: 'float',
  };
  const labels = {
    type: 'map',
    'key-id': 2,
    key: 'string',
    'value-id': 3,
    'value-required': false,
    value: numbers,
  };
  const type = {
    type: 'struct',
    fields: [
      field(1, 'labels', labels),
      field(5, 'recorded_at', 'timestamp_ns'),
    ],
  };
  const expression = {
    op: 'not-null',
    child: apply(
      'if_else',
      { op: 'is-null', child: ref(6) },
      literal({ 1: { keys: ['a'], values: [[4.25, null]] }, 5: -1n }, type),
      literal(null, type),
    ),
  };
  const wire = parseIcebergJson(
    stringifyIcebergJson(serializeIcebergPredicate(schema, expression)),
  );
  const [, data] = wire.child.arguments;
  assert.deepEqual(data['data-type'], type);
  assert.deepEqual(data.value, {
    1: { keys: ['a'], values: [[4.25, null]] },
    5: '1969-12-31T23:59:59.999999999',
  });
  const bound = bindPredicate(schema, parseRestPredicate(schema, wire));
  assert.equal(bound.evaluate({ score: null }), true);
  assert.equal(bound.evaluate({ score: 1 }), false);

  const custom = { type: 'not-null', child: call('labels_count', data) };
  const parsed = parseRestPredicate(schema, custom, true, true);
  const resolved = bindPredicate(schema, parsed, true, true, (ref, types) => {
    assert.equal(ref, 'labels_count');
    assert.deepEqual(types, [type]);
    return {
      type: 'int',
      evaluate(value) {
        assert.deepEqual(value, {
          labels: new Map([['a', [4.25, null]]]),
          recorded_at: -1n,
        });
        return value.labels.size;
      },
    };
  });
  assert.equal(resolved.evaluate({}), true);
  assert.throws(
    () =>
      bindPredicate(schema, {
        op: 'eq',
        left: literal([], numbers),
        right: literal([], numbers),
      }),
    /Cannot compare Iceberg expression values/,
  );
  const badType = { ...numbers, 'element-id': 0 };
  assert.throws(
    () =>
      parseRestPredicate(schema, {
        type: 'is-null',
        child: literal([], badType),
      }),
    /field ID 0/,
  );
});

test(
  'rejects null and NaN comparison constants while preserving nullable function arguments',
  () => {
    for (const value of [null, NaN]) {
      for (const predicate of [
        { op: 'eq', left: ref(6), right: literal(value, 'double') },
        { op: 'eq', column: 'score', value },
        {
          op: 'in',
          child: ref(6),
          values: [literal(1, 'double'), literal(value, 'double')],
        },
        { op: 'in', column: 'score', values: [1, value] },
      ]) {
        assert.throws(
          () => serializeIcebergPredicate(schema, predicate),
          /cannot use a null or NaN literal/,
        );
      }
    }
    const predicate = {
      op: 'eq',
      right: ref(1),
      left: apply(
        'if_else',
        { op: 'is-null', child: ref(6) },
        literal(1n, 'long'),
        literal(null, 'long'),
      ),
    };
    const wire = parseIcebergJson(
      stringifyIcebergJson(serializeIcebergPredicate(schema, predicate)),
    );
    const bound = bindPredicate(schema, parseRestPredicate(schema, wire));
    assert.equal(bound.evaluate({ id: 1n, score: null }), true);
    assert.equal(bound.evaluate({ id: 1n, score: 2 }), false);
  },
);

test(
  'preserves legacy residual comparison semantics inside current function arguments',
  () => {
    const legacy = { type: 'lt', term: 'score', value: 3 };
    const modern = { type: 'lt', left: ref(6), right: 3 };
    const nested = (condition) =>
      eq(apply('identity', apply('if_else', condition, 1, 0)), 1);
    const bind = (expression, residual) =>
      bindPredicate(schema, parseRestPredicate(schema, expression), residual);
    const legacyResidual = bind(legacy, true);
    const legacyNested = bind(nested(legacy), true);
    const modernNested = bind(nested(modern), true);
    assert.equal(legacyResidual.evaluate({ score: null }), true);
    for (const score of [null, 0, 3, 4, NaN]) {
      assert.equal(
        legacyNested.evaluate({ score }),
        legacyResidual.evaluate({ score }),
      );
    }
    assert.equal(modernNested.evaluate({ score: null }), false);
    assert.equal(bind(nested(legacy), false).evaluate({ score: null }), false);
  },
);

test(
  'preserves large floating-point numbers and exact longs across JSON scan filters',
  () => {
    const numericSchema = {
      ...schema,
      fields: [...schema.fields, field(7, 'float_score', 'float')],
    };
    const bindWire = (value) =>
      bindPredicate(
        numericSchema,
        parseRestPredicate(numericSchema, parseIcebergJson(value)),
      );
    const doubleValue = 2 ** 53;
    const floatInput = 2 ** 55 + 2 ** 31 + 8;
    for (const [id, name, input, value] of [
      [6, 'score', doubleValue, doubleValue],
      [7, 'float_score', floatInput, Math.fround(floatInput)],
    ]) {
      const predicate = { op: 'eq', left: ref(id), right: literal(input) };
      const wire = stringifyIcebergJson(
        serializeIcebergPredicate(numericSchema, predicate),
      );
      assert.match(wire, /"right":\d+\.0}/);
      assert.equal(bindWire(wire).evaluate({ [name]: value }), true);
    }

    const exact = 9007199254740993n;
    const typedDouble = bindWire(
      stringifyIcebergJson(eq(ref(6), literal(exact, 'double'))),
    );
    assert.equal(typedDouble.evaluate({ score: doubleValue }), true);
    for (const expression of [
      eq(ref(1), literal(exact, 'long')),
      { type: 'eq', term: 'id', value: exact },
    ]) {
      const predicate = bindWire(stringifyIcebergJson(expression));
      assert.equal(predicate.evaluate({ id: exact }), true);
      assert.equal(predicate.evaluate({ id: exact - 1n }), false);
    }
  },
);

test(
  'rounds large integer JSON literals directly to float32 in comparisons and IN sets',
  () => {
    const numericSchema = {
      ...schema,
      fields: [...schema.fields, field(7, 'float_score', 'float')],
    };
    const bindWire = (expression) =>
      bindPredicate(
        numericSchema,
        parseRestPredicate(
          numericSchema,
          parseIcebergJson(stringifyIcebergJson(expression)),
        ),
      );
    const lower = 2 ** 55;
    const upper = lower + 2 ** 32;
    const halfway = (1n << 55n) + (1n << 31n);
    const comparison = bindWire(eq(ref(7), literal(halfway + 1n, 'float')));
    assert.equal(comparison.evaluate({ float_score: upper }), true);
    assert.equal(comparison.evaluate({ float_score: lower }), false);
    const membership = bindWire({
      type: 'in',
      child: ref(7),
      values: {
        type: 'literals',
        'data-type': 'float',
        values: [halfway, -halfway - 1n],
      },
    });
    assert.equal(membership.evaluate({ float_score: lower }), true);
    assert.equal(membership.evaluate({ float_score: -upper }), true);
    assert.equal(membership.evaluate({ float_score: -lower }), false);
    assert.throws(
      () => bindWire(eq(ref(7), literal(3.5e38, 'float'))),
      /float expression literal is out of range/,
    );
    assert.throws(
      () => bindWire(eq(ref(7), literal(1n << 128n, 'float'))),
      /float expression literal is out of range/,
    );
    assert.throws(
      () => bindWire(eq(ref(6), literal(1n << 1024n, 'double'))),
      /double expression literal is out of range/,
    );
  },
);

test('opts into current expression encoding for scan filters', () => {
  const where = {
    op: 'eq',
    left: call(['bucket'], literal(97), ref(1)),
    right: literal(25),
  };
  const range = { 'snapshot-id': 9n };
  const filter = eq(apply('bucket', 97, ref(1)), 25);
  assert.deepEqual(
    scanRequest(schema, range, { where, predicateEncoding: 'current' }, false)
      .filter,
    filter,
  );
  assert.equal(
    bindPredicate(schema, parseRestPredicate(schema, filter)).evaluate({
      id: 34n,
    }),
    true,
  );
  const legacy = scanRequest(
    schema,
    range,
    { where, predicateEncoding: 'legacy', limit: 1 },
    false,
  );
  assert.equal(legacy.filter, undefined);
  assert.equal(legacy['min-rows-requested'], undefined);
  const simple = { op: 'eq', column: 'id', value: 34n };
  assert.deepEqual(
    scanRequest(schema, range, { where: simple }, false).filter,
    { type: 'eq', term: 'id', value: 34n },
  );
  assert.deepEqual(
    scanRequest(
      schema,
      range,
      { where: simple, predicateEncoding: 'current' },
      false,
    ).filter,
    eq({ type: 'reference', name: 'id' }, literal(34n, 'long')),
  );
  const mixed = {
    op: 'or',
    predicates: [where, { op: 'gt', column: 'score', value: 0 }],
  };
  const mixedFilter = {
    type: 'or',
    left: filter,
    right: { type: 'gt', term: 'score', value: 0 },
  };
  assert.equal(
    scanRequest(schema, range, { where: mixed }, false).filter,
    undefined,
  );
  assert.equal(
    scanRequest(
      schema,
      range,
      { where: mixed, predicateEncoding: 'current' },
      false,
    ).filter,
    undefined,
  );
  assert.equal(
    bindPredicate(
      schema,
      parseRestPredicate(schema, mixedFilter),
      true,
    ).evaluate({ id: 1n, score: NaN }),
    true,
  );
  const conditional = {
    op: 'eq',
    left: call(
      'if_else',
      { op: 'lt', column: 'id', value: 34n },
      literal(0),
      literal(1),
    ),
    right: literal(1),
  };
  assert.equal(
    scanRequest(schema, range, { where: conditional }, false).filter,
    undefined,
  );
  assert.throws(
    () =>
      scanRequest(
        schema,
        range,
        { where: conditional, predicateEncoding: 'current' },
        false,
      ),
    /Use expression operands/,
  );
});

test(
  'server scan requests preserve nested fields that collide with dotted names',
  () => {
    const colliding = {
      ...schema,
      fields: [...schema.fields, field(7, 'details.width', 'int')],
    };
    const column = ['details', 'width'];
    const where = { op: 'eq', column, value: 2 };
    const selection = { 'snapshot-id': 5n };
    const legacy = scanRequest(
      colliding,
      selection,
      { columns: [column], where, limit: 1 },
      false,
    );
    assert.equal(legacy.filter, undefined);
    assert.equal(legacy.select, undefined);
    assert.equal(legacy['min-rows-requested'], undefined);
    const current = scanRequest(
      colliding,
      selection,
      { where, predicateEncoding: 'current' },
      false,
    );
    assert.deepEqual(current.filter, eq(ref(5), literal(2, 'int')));
  },
);

test('legacy REST ordering preserves spec matches under negation', () => {
  const selection = { 'snapshot-id': 5n };
  const where = {
    op: 'not',
    predicate: { op: 'gte', column: 'score', value: 1 },
  };
  const planned = scanRequest(schema, selection, { where }, false).filter;
  const legacyJson = stringifyIcebergJson(planned);
  assert.match(legacyJson, /"value":1\.0/);
  const legacy = parseIcebergJson(legacyJson);
  assert.deepEqual(legacy, {
    type: 'not',
    child: {
      type: 'and',
      left: { type: 'not-nan', term: 'score' },
      right: {
        type: 'and',
        left: { type: 'not-null', term: 'score' },
        right: { type: 'gt-eq', term: 'score', value: 1 },
      },
    },
  });
  const request = scanRequest(
    schema,
    selection,
    { where, predicateEncoding: 'current' },
    false,
  );
  const current = parseIcebergJson(stringifyIcebergJson(request.filter));
  assert.deepEqual(current, {
    type: 'not',
    child: {
      type: 'gt-eq',
      left: { type: 'reference', name: 'score' },
      right: { type: 'literal', 'data-type': 'double', value: 1 },
    },
  });
  for (const filter of [legacy, current]) {
    const residual = parseRestPredicate(schema, filter);
    const bound = bindPredicate(schema, residual, true);
    for (const [score, expected] of [
      [null, true], [NaN, true], [0, true], [1, false], [2, false],
    ]) {
      assert.equal(bound.evaluate({ score }), expected);
    }
  }
});
