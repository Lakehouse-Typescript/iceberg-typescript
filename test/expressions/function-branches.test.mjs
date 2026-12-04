import assert from 'node:assert/strict';
import test from 'node:test';
import {
  builtInFunctionName,
  parseFunctionReference,
} from '../../dist/expressions/function.js';

test('parses string, path, and object function references', () => {
  assert.equal(parseFunctionReference('lower'), 'lower');
  assert.deepEqual(parseFunctionReference(['catalog', 'lower']), [
    'catalog', 'lower',
  ]);
  assert.deepEqual(parseFunctionReference({ identifier: ['lower'] }), {
    identifier: ['lower'],
  });
  assert.deepEqual(parseFunctionReference({
    catalog: null,
    identifier: ['lower'],
  }), { catalog: null, identifier: ['lower'] });
  assert.throws(() => parseFunctionReference(''), /Invalid Iceberg function/);
  assert.throws(
    () => parseFunctionReference('\uD800'),
    /Invalid Iceberg function/,
  );
  assert.throws(() => parseFunctionReference([]), /needs a name/);
  assert.throws(() => parseFunctionReference({
    identifier: ['lower'],
    extra: true,
  }), /Invalid Iceberg function reference/);
});

test('resolves only built-in single-name references', () => {
  assert.equal(builtInFunctionName('lower'), 'lower');
  assert.equal(builtInFunctionName(['lower']), 'lower');
  assert.equal(builtInFunctionName(['catalog', 'lower']), undefined);
  assert.equal(builtInFunctionName({ identifier: ['lower'] }), 'lower');
  assert.equal(builtInFunctionName({
    catalog: 'iceberg_functions',
    identifier: ['lower'],
  }), 'lower');
  assert.equal(builtInFunctionName({
    catalog: 'other',
    identifier: ['lower'],
  }), undefined);
  assert.equal(builtInFunctionName({ identifier: ['schema', 'lower'] }),
    undefined);
});
