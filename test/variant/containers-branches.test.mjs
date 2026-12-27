import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  encodeContainer,
  unpackVariant,
  variantArrayItems,
  variantDictionary,
  variantObjectMembers,
} from '../../dist/variant/containers.js';

const dictionary = {
  names: ['first', 'second'],
  ids: new Map([['first', 0], ['second', 1]]),
};

test('rejects malformed Variant dictionaries and object containers', () => {
  assert.throws(() => variantDictionary(Uint8Array.of(1)), {
    icebergCode: 'CORRUPT_DATA',
  });
  for (const bytes of [
    [1, 0, 1],
    [1, 1, 0, 255, 65],
    [1, 0, 0, 65],
  ]) {
    assert.throws(() => variantDictionary(Uint8Array.from(bytes)), {
      icebergCode: 'CORRUPT_DATA',
    });
  }
  assert.throws(() => variantDictionary(Uint8Array.of(0)), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });

  assert.throws(() => variantObjectMembers(Uint8Array.of(0), dictionary), {
    icebergCode: 'CORRUPT_DATA',
  });
  const invalidObjects = [
    [2, 0],
    [2, 0, 1, 65],
    [2, 1, 0, 1, 1, 65],
    [2, 1, 2, 0, 1, 65],
    [2, 2, 0, 0, 0, 1, 2, 65, 66],
    [2, 2, 0, 0, 0, 3, 2, 65, 66],
  ];
  for (const bytes of invalidObjects) {
    assert.throws(
      () => variantObjectMembers(Uint8Array.from(bytes), dictionary),
      { icebergCode: 'CORRUPT_DATA' },
    );
  }
});

test('rejects malformed Variant arrays and unpacked values', () => {
  assert.throws(() => [...variantArrayItems(Uint8Array.of(2))], {
    icebergCode: 'CORRUPT_DATA',
  });
  for (const bytes of [
    [3, 0],
    [3, 0, 1],
    [3, 2, 0],
    [3, 1, 0, 0],
  ]) {
    assert.throws(() => [...variantArrayItems(Uint8Array.from(bytes))], {
      icebergCode: 'CORRUPT_DATA',
    });
  }
  assert.throws(() => unpackVariant(Uint8Array.of(0)), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.throws(() => unpackVariant(Uint8Array.of(1, 0, 0)), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => unpackVariant(Uint8Array.of(1, 0, 1, 0)), {
    icebergCode: 'CORRUPT_DATA',
  });
});

test('uses four-byte offsets for large Variant containers', () => {
  const bytes = encodeContainer([new Uint8Array(0x1000000)]);
  assert.equal(((bytes[0] >>> 2) & 3) + 1, 4);
  assert.equal([...variantArrayItems(bytes)][0].byteLength, 0x1000000);
});

test('reads Variant fields in physical order across offset widths', () => {
  const names = ['a', 'b', 'c'];
  const dict = { names, ids: new Map(names.map((name, i) => [name, i])) };
  for (const width of [1, 2, 3, 4]) {
    for (const offsets of [[0, 1, 2], [2, 0, 1], [0, 2, 1]]) {
      const value = Buffer.alloc(5 + 4 * width + 3);
      value.set([2 | ((width - 1) << 2), 3, 0, 1, 2]);
      [...offsets, 3].forEach((offset, i) =>
        value.writeUIntLE(offset, 5 + i * width, width),
      );
      value.set([0, 4, 8], value.length - 3);
      const members = variantObjectMembers(value, dict);
      assert.deepEqual([...members.values()].map(m => m.bytes[0]), [0, 4, 8]);
      names.forEach((name, i) =>
        assert.equal(members.get(name).bytes[0], offsets[i] * 4),
      );
    }
  }
});
