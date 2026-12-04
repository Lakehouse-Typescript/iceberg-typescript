import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  requiredIndexedValue,
  requiredValue,
} from '../../dist/required-value.js';

test('accepts present values and rejects nullish values', () => {
  assert.equal(requiredValue(0, 'zero'), 0);
  assert.equal(requiredValue(false, 'false'), false);
  assert.equal(requiredValue('', 'empty'), '');
  assert.throws(() => requiredValue(undefined, 'missing'), {
    message: 'missing must be present',
  });
  assert.throws(() => requiredValue(null, 'null'), {
    message: 'null must be present',
  });
});

test('includes the index when an array-like value is missing', () => {
  assert.equal(requiredIndexedValue(['value'], 0, 'entry'), 'value');
  assert.throws(() => requiredIndexedValue([], 2, 'entry'), {
    message: 'entry at index 2 must be present',
  });
});
