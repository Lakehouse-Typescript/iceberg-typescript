import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  isAbsolute,
  join,
  posix,
  resolve,
  sep,
} from '../../dist/web/storage/path.js';

test('normalizes browser paths while keeping relative joins relative', () => {
  assert.equal(sep, '/');
  assert.equal(isAbsolute('/warehouse/table'), true);
  assert.equal(isAbsolute('warehouse/table'), false);
  assert.equal(join('warehouse', '.', 'events/../daily/'), 'warehouse/daily/');
  assert.equal(join('/warehouse', '../table'), '/table');
  assert.equal(join('/warehouse', '..'), '/');
  assert.equal(join('../../events', '../table'), '../../table');
  assert.equal(join('', ''), '.');
});

test('resolves paths from the virtual root and stops at an absolute path', () => {
  assert.equal(resolve('warehouse', 'events', '../daily'), '/warehouse/daily');
  assert.equal(resolve('ignored', '/warehouse', '../table'), '/table');
  assert.equal(posix.resolve('/warehouse//daily/..'), '/warehouse');
  assert.equal(resolve(), '/');
});

test('rejects non-string path components', () => {
  assert.throws(() => join('warehouse', 1), TypeError);
  assert.throws(() => resolve('warehouse', 1), TypeError);
});
