import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeParquet,
  encodeParquet,
} from '../../dist/entrypoints/parquet.js';
import {
  decodeVariant,
  encodeVariant,
  isVariantScalar,
  variantScalar,
} from '../../dist/entrypoints/variant.js';
import {
  variantArrayItems,
  variantDictionary,
  variantObjectMembers,
} from '../../dist/variant/index.js';
import { readVariantPrimitive } from '../../dist/variant/values.js';
import { signedBytes } from '../../dist/values/index.js';
import {
  compareRows,
  enabled,
  int,
  raw,
  rowsOf,
  schema,
  short,
  variant,
} from './shredding-fixture.mjs';

test(
  'encodeVariant preserves nested objects, exact numbers and arbitrary binary values',
  async () => {
    const inputBytes = Uint8Array.of(0, 255, 12);
    const longString = '雪'.repeat(25);
    const input = {
      items: [
        { count: 9_007_199_254_740_993n },
        { count: -9_223_372_036_854_775_808n },
        true,
        null,
      ],
      ['__proto__']: false,
      'a.b': longString,
      ratio: -0,
      raw: inputBytes,
    };
    const encoded = encodeVariant(input);
    inputBytes[0] = 100;
    const dictionary = variantDictionary(encoded.metadata);
    assert.equal(encoded.metadata[0] & 0x10, 0);
    assert.equal(dictionary.names.filter((name) => name === 'count').length, 1);
    const fields = variantObjectMembers(encoded.value, dictionary);
    assert.deepEqual(
      [...fields.keys()],
      ['__proto__', 'a.b', 'items', 'ratio', 'raw'],
    );
    assert.equal(readVariantPrimitive(fields.get('__proto__').bytes), false);
    assert.equal(readVariantPrimitive(fields.get('a.b').bytes), longString);
    assert.equal(readVariantPrimitive(fields.get('ratio').bytes), -0);
    assert.deepEqual(
      [...readVariantPrimitive(fields.get('raw').bytes)],
      [0, 255, 12],
    );
    const [first, second, present, nil] = variantArrayItems(
      fields.get('items').bytes,
    );
    assert.equal(
      readVariantPrimitive(
        variantObjectMembers(first, dictionary).get('count').bytes,
      ),
      9_007_199_254_740_993n,
    );
    assert.equal(
      readVariantPrimitive(
        variantObjectMembers(second, dictionary).get('count').bytes,
      ),
      -9_223_372_036_854_775_808n,
    );
    assert.equal(readVariantPrimitive(present), true);
    assert.deepEqual([...nil], [0]);
    const rows = rowsOf([encoded, encodeVariant(null), null]);
    assert.deepEqual(
      compareRows(
        await decodeParquet(encodeParquet(schema, rows, enabled), schema),
      ),
      compareRows(rows),
    );
  },
);

test(
  'decodes alternating containers up to the Java Variant depth limit',
  () => {
    let input = null;
    for (let depth = 0; depth < 1000; depth++) {
      input = depth % 2 === 0 ? [input] : { child: input };
    }
    let result = decodeVariant(encodeVariant(input));
    for (let depth = 0; depth < 1000; depth++) {
      result = depth % 2 === 0 ? result.child : result[0];
    }
    assert.equal(result, null);
    for (const nested of [[input], { child: input }]) {
      assert.throws(() => decodeVariant(encodeVariant(nested)), {
        icebergCode: 'DATA_SIZE_LIMIT',
        message: 'Variant nesting depth exceeds 1000',
      });
    }
  },
);

test(
  'encodeVariant handles wide values and rejects inputs that cannot be represented',
  () => {
    const object = Object.fromEntries(
      Array.from({ length: 300 }, (_, index) => [
        'key' + String(index).padStart(3, '0'),
        BigInt(index),
      ]),
    );
    const encoded = encodeVariant([object, object, ...Array(300).fill(null)]);
    const dictionary = variantDictionary(encoded.metadata);
    assert.equal(encoded.metadata[0] & 0x10, 0x10);
    assert.equal(dictionary.names.length, 300);
    const items = [...variantArrayItems(encoded.value)];
    assert.equal(items.length, 302);
    assert.deepEqual(items[0], items[1]);
    assert.equal(
      readVariantPrimitive(
        variantObjectMembers(items[1], dictionary).get('key299').bytes,
      ),
      299n,
    );
    assert.equal(
      readVariantPrimitive(encodeVariant(9_223_372_036_854_775_807n).value),
      9_223_372_036_854_775_807n,
    );
    assert.equal(readVariantPrimitive(encodeVariant(Infinity).value), Infinity);
    assert.throws(
      () => encodeVariant(9_223_372_036_854_775_808n),
      /does not fit/,
    );
    assert.throws(
      () => encodeVariant({ value: undefined }),
      /Unsupported Variant input/,
    );
    assert.throws(() => encodeVariant(Array(1)), /sparse array/);
    assert.throws(() => encodeVariant(new Map()), /plain objects/);
    assert.throws(
      () => encodeVariant(String.fromCharCode(0xd800)),
      /unpaired surrogate/,
    );
    assert.throws(
      () => encodeVariant({ [String.fromCharCode(0xd800)]: 1 }),
      /unpaired surrogate/,
    );
    const cycle = {};
    cycle.self = [cycle];
    assert.throws(() => encodeVariant(cycle), /contains a cycle/);
  },
);

test(
  'decodeVariant returns exact JavaScript values for every Parquet Variant scalar',
  () => {
    const decimal = (type, unscaled, width, scale) =>
      raw(type, [scale, ...signedBytes(unscaled, width).reverse()]);
    const large = -12345678901234567890123456789012345678n;
    const timestamp = -9_007_199_254_740_993n;
    const uuid = '12345678-90ab-cdef-1234-567890abcdef';
    const scalars = [
      [raw(0), null],
      [raw(1), true],
      [raw(2), false],
      [int(3, -127, 1), -127n],
      [int(4, -256, 2), -256n],
      [int(5, -50_000, 4), -50_000n],
      [int(6, 9_223_372_036_854_775_807n, 8), 9_223_372_036_854_775_807n],
      [raw(7, [0, 0, 0, 0, 0, 0, 0, 128]), -0],
      [decimal(8, 1n, 4, 20), { type: 'decimal', unscaled: 1n, scale: 20 }],
      [
        decimal(9, 10_000_000_000n, 8, 3),
        { type: 'decimal', unscaled: 10_000_000_000n, scale: 3 },
      ],
      [
        decimal(10, large, 16, 2),
        { type: 'decimal', unscaled: large, scale: 2 },
      ],
      [int(11, -1, 4), { type: 'date', value: -1 }],
      [int(12, timestamp, 8), { type: 'timestamptz', value: timestamp }],
      [int(13, timestamp, 8), { type: 'timestamp', value: timestamp }],
      [raw(14, [0, 0, 192, 63]), { type: 'float', value: 1.5 }],
      [raw(15, [2, 0, 0, 0, 0, 255]), Uint8Array.of(0, 255)],
      [raw(16, [3, 0, 0, 0, ...Buffer.from('雪')]), '雪'],
      [short('hi'), 'hi'],
      [int(17, 86_399_999_999n, 8), { type: 'time', value: 86_399_999_999n }],
      [int(18, timestamp, 8), { type: 'timestamptz_ns', value: timestamp }],
      [int(19, timestamp, 8), { type: 'timestamp_ns', value: timestamp }],
      [
        raw(20, Buffer.from(uuid.replaceAll('-', ''), 'hex')),
        { type: 'uuid', value: uuid },
      ],
    ];
    for (const [bytes, expected] of scalars) {
      const decoded = decodeVariant(variant(bytes));
      assert.deepEqual(decoded, expected);
      assert.deepEqual(decodeVariant(encodeVariant(decoded)), expected);
    }
    assert.throws(
      () =>
        encodeVariant(
          variantScalar({ type: 'decimal', unscaled: 1n, scale: 39 }),
        ),
      /decimal scale/,
    );
    assert.throws(
      () =>
        encodeVariant(
          variantScalar({ type: 'decimal', unscaled: 10n ** 38n, scale: 0 }),
        ),
      /decimal precision/,
    );
  },
);

test(
  'decodeVariant handles nested fields and rejects invalid values without aliasing their bytes',
  () => {
    const object = {
      ['__proto__']: { flag: true },
      constructor: [
        null,
        { type: 'date', value: 'literal' },
        variantScalar({ type: 'date', value: 10 }),
      ],
      raw: Uint8Array.of(0, 255),
    };
    const encoded = encodeVariant(object);
    const decoded = decodeVariant(encoded);
    assert.deepEqual(decoded, object);
    assert.equal(Object.getPrototypeOf(decoded), Object.prototype);
    assert.equal(isVariantScalar(decoded.constructor[1]), false);
    assert.equal(isVariantScalar(decoded.constructor[2]), true);
    encoded.value.fill(0);
    assert.deepEqual(decoded.raw, Uint8Array.of(0, 255));
    const metadata = encodeVariant({ a: 1n, b: 2n }).metadata;
    assert.deepEqual(
      decodeVariant(
        variant(Uint8Array.of(2, 2, 0, 1, 1, 0, 2, 4, 8), metadata),
      ),
      { a: false, b: true },
    );
    assert.throws(
      () =>
        decodeVariant(
          variant(Uint8Array.of(2, 2, 0, 0, 0, 1, 2, 4, 8), metadata),
        ),
      /Invalid Variant object member/,
    );
    assert.throws(
      () => decodeVariant(variant(raw(0), Uint8Array.of(2, 0, 0))),
      /Unsupported Variant metadata version/,
    );
    assert.throws(
      () => decodeVariant(variant(raw(0, [1]))),
      /Invalid or unsupported Variant value/,
    );
    assert.throws(
      () => decodeVariant(variant(raw(6))),
      /Invalid or unsupported Variant value/,
    );
    assert.throws(
      () => decodeVariant(variant(raw(63))),
      /Invalid or unsupported Variant value/,
    );
    assert.throws(
      () => decodeVariant(variant(int(17, 86_400_000_000n, 8))),
      /within the day/,
    );
  },
);

test('uses the same nesting limit for Variant encoding and decoding', () => {
  let input = null;
  for (let depth = 0; depth < 1_000; depth++) {
    input = [input];
  }
  let decoded = decodeVariant(encodeVariant(input));
  for (let depth = 0; depth < 1_000; depth++) {
    assert.equal(decoded.length, 1);
    [decoded] = decoded;
  }
  assert.equal(decoded, null);
  assert.throws(() => encodeVariant([input]), /Variant nesting depth/);
});
