import assert from 'node:assert/strict';
import test from 'node:test';
import { planIdentityRange } from '../../dist/scan/planning/identity-range.js';

test('keeps the residual when an identity partition misses the range', () => {
  const where = { op: 'eq', column: 'id', value: 3 };
  const plan = planIdentityRange(
    { 'format-version': 2 },
    {
      type: 'struct',
      fields: [{ id: 1, name: 'id', type: 'int' }],
    },
    [{
      'spec-id': 0,
      fields: [{
        'source-id': 1,
        'field-id': 1000,
        name: 'id',
        transform: 'identity',
      }],
    }],
    { where },
    () => new Set(),
  );

  assert.ok(plan);
  assert.equal(plan.residual({
    specId: 0,
    file: { partition: { id: 2 } },
  }), where);
  assert.equal(plan.residual({
    specId: 0,
    file: { partition: { id: 3 } },
  }), undefined);
});
