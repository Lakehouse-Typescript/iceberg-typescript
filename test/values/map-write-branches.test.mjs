import assert from 'node:assert/strict';
import test from 'node:test';
import {
  checkMapKeys,
  mapWriteEntries,
} from '../../dist/values/map-write.js';
import { mapEntries, mapValue } from '../../dist/values/map.js';

test('normalizes map keys from object and pair-list inputs', () => {
  assert.deepEqual(
    [...mapWriteEntries({ region: 'north' }, 'string')],
    [['region', 'north']],
  );
  assert.deepEqual(
    [...mapWriteEntries([['region', 'north']], 'string')],
    [['region', 'north']],
  );
  assert.equal(mapWriteEntries(42, 'int'), undefined);
  assert.throws(
    () => mapWriteEntries([['same', 1], ['same', 2]], 'string'),
    /Duplicate map key/,
  );
  assert.throws(
    () => checkMapKeys([[-0, 'negative'], [0, 'positive']], 'int'),
    /Duplicate map key/,
  );
  checkMapKeys([['variant-key', 1]], 'variant');
  checkMapKeys([['file-key', 1]], 'file');
});

test('validates nested list, map, and struct keys', () => {
  const listType = { type: 'list', element: 'int' };
  assert.throws(
    () => checkMapKeys([['not-a-list', 1]], listType),
    /Expected a map key list/,
  );
  assert.throws(
    () => checkMapKeys([[[1, 2], 1], [[1, 2], 2]], listType),
    /Duplicate map key/,
  );

  const mapType = { type: 'map', key: 'string', value: 'int' };
  assert.throws(
    () => checkMapKeys([[42, 1]], mapType),
    /Expected a map key map/,
  );
  checkMapKeys([[new Map([['key', 1]]), 1]], mapType);

  const structType = {
    type: 'struct',
    fields: [{
      id: 1,
      name: 'region',
      required: true,
      type: 'string',
      'write-default': 'north',
    }],
  };
  assert.throws(
    () => checkMapKeys([[{}, 1], [{ region: 'north' }, 2]], structType),
    /Duplicate map key/,
  );
});

test('returns no map entries for malformed pair lists', () => {
  assert.deepEqual(mapValue([['key', 'value']]), new Map([['key', 'value']]));
  assert.equal(mapEntries([[1]]), undefined);
  assert.equal(mapEntries({ key: 'value' }), undefined);
});
