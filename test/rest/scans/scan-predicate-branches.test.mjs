import assert from 'node:assert/strict';
import { test } from 'node:test';
import { wirePredicate } from '../../../dist/catalog/rest/scan/predicate.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'score', type: 'double', required: false },
    { id: 3, name: 'ratio', type: 'float', required: true },
    { id: 4, name: 'time', type: 'timestamp' },
    {
      id: 5,
      name: 'details',
      type: {
        type: 'struct',
        fields: [{ id: 6, name: 'width', type: 'int', required: true }],
      },
    },
    { id: 7, name: 'details.width', type: 'int', required: true },
    { id: 8, name: 'geo', type: 'geometry' },
  ],
};

function legacy(predicate, options = {}) {
  return wirePredicate(schema, predicate, options.redact, 'legacy');
}

test('encodes legacy literals, compounds, transforms, and null guards', () => {
  assert.deepEqual(legacy({ op: 'eq', column: 'id', value: 4 }), {
    type: 'eq', term: 'id', value: 4n,
  });
  assert.deepEqual(legacy({
    op: 'in', column: 'id', values: [2, 4],
  }), { type: 'in', term: 'id', values: [2n, 4n] });
  assert.equal(legacy({ op: 'in', column: 'id', values: [] }), false);
  assert.equal(legacy({ op: 'and', predicates: [] }), true);
  assert.equal(legacy({ op: 'or', predicates: [] }), false);
  assert.deepEqual(legacy({
    op: 'or', predicates: [
      { op: 'eq', column: 'id', value: 1 },
      { op: 'eq', column: 'id', value: 2 },
    ],
  }), {
    type: 'or',
    left: { type: 'eq', term: 'id', value: 1n },
    right: { type: 'eq', term: 'id', value: 2n },
  });
  assert.deepEqual(legacy({
    op: 'eq', column: 'id', transform: 'bucket[16]', value: 3,
  }), {
    type: 'eq',
    term: { type: 'transform', transform: 'bucket[16]', term: 'id' },
    value: 3,
  });

  const guarded = legacy({ op: 'lt', column: 'score', value: 0.5 });
  assert.equal(guarded.type, 'and');
  assert.equal(guarded.left.type, 'not-nan');
  assert.equal(guarded.right.type, 'and');
  assert.equal(guarded.right.left.type, 'not-null');
  assert.deepEqual(legacy({ op: 'is-null', column: 'id' }), {
    type: 'is-null', term: 'id',
  });
});

test('skips unsafe legacy filters and unsupported wire columns', () => {
  assert.equal(legacy({ op: 'eq', column: 'score', value: 0 }), undefined);
  assert.equal(legacy({ op: 'eq', column: 'ratio', value: 0 }), undefined);
  assert.equal(legacy({ op: 'eq', column: 'ratio', value: 1e100 }), undefined);
  assert.equal(legacy({
    op: 'in', column: 'ratio', values: [0, 1],
  }), undefined);
  assert.equal(legacy({ op: 'eq', column: 'ratio', value: Infinity }),
    undefined);
  assert.equal(legacy({ op: 'eq', column: 'time', value: 1 }),
    undefined);
  assert.equal(legacy({ op: 'eq', column: 'time', value: 1 }, {
    redact: true,
  }).value, '[redacted]');
  assert.equal(legacy({ op: 'eq', column: 'details.width', value: 2 }),
    undefined);
  assert.throws(() => legacy({ op: 'eq', column: 'missing', value: 1 }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('skips runtime and spatial predicates in either encoding', () => {
  const spatial = {
    op: 'bbox-intersects',
    column: 'geo',
    bounds: { xmin: 0, xmax: 1, ymin: 0, ymax: 1 },
  };
  assert.equal(legacy(spatial), undefined);
  assert.equal(legacy({ op: 'not', predicate: spatial }), undefined);
  assert.equal(legacy({ op: 'and', predicates: [
    { op: 'eq', column: 'id', value: 1 }, spatial,
  ] }), undefined);
  assert.equal(wirePredicate(schema, spatial, false, 'current'), undefined);
  assert.equal(wirePredicate(schema, {
    op: 'runtime', evaluate: () => true,
  }, false, 'current'), undefined);
});
