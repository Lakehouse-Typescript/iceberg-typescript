import assert from 'node:assert/strict';
import { test } from 'node:test';
import { wideRowFactory } from '../../dist/rows/wide-row-factory.js';

test(
  'row factories preserve literal property names, projection order, and ownership',
  () => {
    const names = [
      'a.b',
      '__proto__',
      'constructor',
      '"quoted"\nfield',
      'back\\slash',
    ];
    const indexes = [3, 1, 4, 2, 0];
    const values = [10, 20, 30, 40, 50];
    const source = [
      ['values', values, indexes],
      ['columns', indexes.map((index) => [0, values[index]])],
      [
        'readers',
        indexes.map((index) => (row) => (row === 1 ? values[index] : null)),
      ],
    ];
    const expected = Object.fromEntries(
      names.map((name, i) => [name, values[indexes[i]]]),
    );
    for (const [kind, input, projection] of source) {
      const factory = wideRowFactory(names, kind, projection);
      const row = factory(input, 1);
      assert.deepEqual(row, expected);
      assert.deepEqual(Object.keys(row), names);
      assert.equal(Object.getPrototypeOf(row), Object.prototype);
      assert.ok(Object.hasOwn(row, '__proto__'));
      row.__proto__ = 'changed';
      assert.deepEqual(factory(input, 1), expected);
    }

    const pair = ['__proto__', '"quoted"'];
    const columns = [
      [1, 2],
      [3, 4],
    ];
    for (const [kind, input] of [
      ['columns', columns],
      ['readers', columns.map((column) => (row) => column[row])],
    ]) {
      const makePair = wideRowFactory(pair, kind);
      const first = makePair(input, 0);
      assert.deepEqual(first, { ['__proto__']: 1, ['"quoted"']: 3 });
      assert.deepEqual(Object.keys(first), pair);
      first.__proto__ = 'changed';
      assert.deepEqual(makePair(input, 0), {
        ['__proto__']: 1,
        ['"quoted"']: 3,
      });
      assert.deepEqual(makePair(input, 1), {
        ['__proto__']: 2,
        ['"quoted"']: 4,
      });
    }
  },
);
