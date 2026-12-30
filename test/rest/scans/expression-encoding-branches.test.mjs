import assert from 'node:assert/strict';
import test from 'node:test';
import {
  encodeCurrentPredicate,
  wireColumnName,
} from '../../../dist/expression-json/encode.js';
import {
  field,
  literal,
  ref,
  schema,
} from '../expressions-fixture.mjs';

function expectCode(run, code) {
  assert.throws(run, (error) => error?.icebergCode === code);
}

test('encodes redacted literals and rejects unsupported literal values', () => {
  const secret = { type: 'literal', value: 'private' };
  assert.deepEqual(encodeCurrentPredicate(schema, {
    op: 'eq', left: secret, right: secret,
  }, { redact: true }), {
    type: 'eq', left: '[redacted]', right: '[redacted]',
  });

  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'eq', left: ref(6), right: { type: 'literal', value: undefined },
  }), 'INVALID_ARGUMENT');
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'eq', left: ref(6), right: literal(Infinity),
  }), 'UNSUPPORTED_FEATURE');
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'eq', left: ref(6), right: literal('1.5', 'double'),
  }), 'UNSUPPORTED_FEATURE');
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'eq', left: ref(6), right: literal([]),
  }), 'INVALID_ARGUMENT');
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'eq',
    left: ref(6),
    right: literal({}, { type: 'struct', fields: [] }),
  }), 'INVALID_ARGUMENT');
});

test('encodes references and rejects unknown or dotted field names', () => {
  assert.deepEqual(encodeCurrentPredicate(schema, {
    op: 'eq', left: ref(1), right: { type: 'reference', name: 'details.width' },
  }), {
    type: 'eq',
    left: { type: 'reference', id: 1 },
    right: { type: 'reference', name: 'details.width' },
  });
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'is-null', child: { type: 'reference', id: 999 },
  }), 'INVALID_ARGUMENT');
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'is-null', child: { type: 'reference', name: 'missing' },
  }), 'INVALID_ARGUMENT');

  const dotted = field(7, 'details.width', 'int');
  const dottedSchema = { ...schema, fields: [...schema.fields, dotted] };
  assert.equal(wireColumnName(dottedSchema, [dotted]), undefined);
});

test('handles transformed, custom, and unsupported column predicates', () => {
  const predicate = {
    op: 'eq', column: 'id', transform: 'bucket[16]', value: 3,
  };
  const transformed = encodeCurrentPredicate(schema, predicate);
  assert.equal(transformed.type, 'eq');
  assert.equal(transformed.left.type, 'apply');
  const identity = encodeCurrentPredicate(schema, {
    op: 'eq', column: 'score', transform: 'identity', value: 1,
  });
  assert.equal(identity.left.function.identifier[0], 'identity');

  const encoded = { type: 'custom-predicate' };
  assert.equal(encodeCurrentPredicate(schema, predicate, {
    encodeColumn: () => encoded,
  }), encoded);
  assert.deepEqual(encodeCurrentPredicate(schema, {
    op: 'is-null', column: 'score',
  }), {
    type: 'is-null',
    child: { type: 'reference', name: 'score' },
  });

  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'eq', column: 'id', transform: 'void', value: 3,
  }), 'UNSUPPORTED_FEATURE');
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'bbox-intersects',
    column: 'score',
    bounds: { xmin: 0, xmax: 1, ymin: 0, ymax: 1 },
  }), 'UNSUPPORTED_FEATURE');
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'eq', column: 'missing', value: 3,
  }), 'INVALID_ARGUMENT');
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'eq', column: 'details', value: 3,
  }), 'INVALID_ARGUMENT');
});

test('rejects runtime and extract nodes and handles empty compounds', () => {
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'runtime', evaluate: () => true,
  }), 'INVALID_ARGUMENT');
  expectCode(() => encodeCurrentPredicate(schema, {
    op: 'eq',
    left: {
      type: 'extract', source: ref(6), path: ['member'], 'data-type': 'int',
    },
    right: literal(1),
  }), 'UNSUPPORTED_FEATURE');
  assert.equal(encodeCurrentPredicate(schema, {
    op: 'and', predicates: [],
  }), true);
  assert.equal(encodeCurrentPredicate(schema, {
    op: 'or', predicates: [],
  }), false);
  const combined = encodeCurrentPredicate(schema, {
    op: 'and',
    predicates: [
      { op: 'is-null', child: ref(6) },
      { op: 'not-null', child: ref(2) },
    ],
  });
  assert.equal(combined.type, 'and');
});
