import assert from 'node:assert/strict';
import test from 'node:test';
import {
  parquetVariantRanges,
  parquetVariantStatistics,
} from '../../dist/parquet/read/projection/variant-pruning.js';

const variantField = { id: 7, path: '$.value', members: ['value'] };

function field(element, { fallback, order = true } = {}) {
  return {
    field: variantField,
    typed: { path: 'typed', element, order },
    ...(fallback && { fallback }),
  };
}

function bounds(field, stats, type = 'int', recordCount = 1n) {
  const lookup = typeof stats === 'function'
    ? stats
    : (path) => stats[path];
  return parquetVariantRanges([field], recordCount, lookup)(
    field.field,
    type,
  );
}

function int32(value) {
  const bytes = Buffer.alloc(4);
  bytes.writeInt32LE(value);
  return bytes;
}

function int64(value) {
  const bytes = Buffer.alloc(8);
  bytes.writeBigInt64LE(BigInt(value));
  return bytes;
}

function float64(value) {
  const bytes = Buffer.alloc(8);
  bytes.writeDoubleLE(value);
  return bytes;
}

test('ignores malformed, unordered, and incompatible Variant bounds', () => {
  const cases = [
    [
      field({ name: 'value', type: 'INT32' }),
      { minValue: {}, maxValue: {}, nullCount: 0n },
    ],
    [
      field({ name: 'value', type: 'DOUBLE' }),
      {
        minValue: Buffer.alloc(7),
        maxValue: float64(Number.NaN),
        nullCount: 0n,
      },
    ],
    [
      field({
        name: 'value', type: 'INT32', logical_type: { type: 'STRING' },
      }),
      { minValue: int32(1), maxValue: int32(2), nullCount: 0n },
    ],
    [
      field({
        name: 'value', type: 'BYTE_ARRAY', logical_type: { type: 'UUID' },
      }),
      {
        minValue: Buffer.alloc(16),
        maxValue: Buffer.alloc(16),
        nullCount: 0n,
      },
    ],
  ];

  for (const [typed, stats] of cases) {
    const range = bounds(typed, { typed: stats });
    assert.equal(range.nulls, true);
    assert.equal(range.lower, undefined);
    assert.equal(range.upper, undefined);
  }

  const uuidField = field({
    name: 'value',
    type: 'FIXED_LEN_BYTE_ARRAY',
    type_length: 16,
    logical_type: { type: 'UUID' },
  });
  const uuid = Buffer.from('00112233445566778899aabbccddeeff', 'hex');
  const uuidRange = bounds(uuidField, {
    typed: { minValue: uuid, maxValue: uuid, nullCount: 0n },
  }, 'uuid');
  assert.equal(uuidRange.lower, '00112233-4455-6677-8899-aabbccddeeff');
  assert.equal(uuidRange.upper, '00112233-4455-6677-8899-aabbccddeeff');

  const stringField = field({
    name: 'value', type: 'BYTE_ARRAY', logical_type: { type: 'STRING' },
  });
  const stringRange = bounds(stringField, {
    typed: {
      minValue: Buffer.from('a'),
      maxValue: Buffer.from('z'),
      nullCount: 0n,
    },
  });
  assert.equal(stringRange.nulls, true);
});

test('checks decimal precision and scale before trusting cast bounds', () => {
  const converted = field({
    name: 'amount', type: 'INT64', converted_type: 'DECIMAL',
    precision: 8, scale: 2,
  });
  const convertedRange = bounds(converted, {
    typed: {
      minValue: int64(0), maxValue: int64(0), nullCount: 0n,
    },
  }, 'decimal(10, 2)');
  assert.equal(convertedRange.nulls, false);
  assert.equal(convertedRange.lower, '0.00');

  const logical = field({
    name: 'amount', type: 'INT64',
    logical_type: { type: 'DECIMAL', precision: 8, scale: 2 },
  });
  assert.equal(
    bounds(logical, {
      typed: { minValue: int64(0), maxValue: int64(0), nullCount: 0n },
    }, 'decimal(10, 2)').nulls,
    false,
  );

  const mismatchedScale = field({
    name: 'amount', type: 'INT64',
    logical_type: { type: 'DECIMAL', precision: 8, scale: 1 },
  });
  assert.equal(
    bounds(mismatchedScale, {
      typed: { minValue: int64(0), maxValue: int64(0), nullCount: 0n },
    }, 'decimal(10, 2)').nulls,
    true,
  );

  const unknownPrecision = field({
    name: 'amount', type: 'INT64', converted_type: 'DECIMAL', scale: 2,
  });
  assert.equal(
    bounds(unknownPrecision, {
      typed: { minValue: int64(0), maxValue: int64(0), nullCount: 0n },
    }, 'decimal(10, 2)').nulls,
    true,
  );
});

test('uses available one-sided bounds and handles floating-point counts', () => {
  const integerField = field({ name: 'value', type: 'INT32' });
  const upperOnly = bounds(integerField, {
    typed: { maxValue: int32(2) },
  });
  assert.equal(upperOnly.lower, undefined);
  assert.equal(upperOnly.upper, 2);
  assert.equal(upperOnly.ordinary, true);

  const floatField = field({ name: 'value', type: 'DOUBLE' });
  const allNaN = bounds(floatField, {
    typed: {
      minValue: float64(0),
      maxValue: float64(0),
      nullCount: 0n,
      nanCount: 1n,
    },
  }, 'double');
  assert.equal(allNaN.nans, true);
  assert.equal(allNaN.ordinary, false);

  const unknownCounts = bounds(floatField, {
    typed: {
      minValue: float64(0),
      maxValue: float64(0),
      nanCount: -1n,
    },
  }, 'double');
  assert.equal(unknownCounts.nulls, true);
  assert.equal(unknownCounts.nans, true);
  assert.equal(unknownCounts.ordinary, true);
});

test('uses shredded fallbacks only when their statistics can contain values', () => {
  const typed = field({ name: 'value', type: 'INT32' });
  const fallbackLeaf = {
    path: 'fallback',
    element: { name: 'value', type: 'BYTE_ARRAY' },
    order: true,
  };
  const withFallback = { ...typed, fallback: fallbackLeaf };
  const typedStats = {
    minValue: int32(1), maxValue: int32(2), nullCount: 0n,
  };

  assert.equal(
    bounds(withFallback, {
      typed: typedStats,
      fallback: { nullCount: 1n },
    }).lower,
    1,
  );
  assert.equal(
    bounds(withFallback, {
      typed: typedStats,
      fallback: {
        minValue: Uint8Array.of(0),
        maxValue: Uint8Array.of(0),
        nullCount: 0n,
      },
    }).upper,
    2,
  );

  const unorderedFallback = {
    ...withFallback,
    fallback: { ...fallbackLeaf, order: false },
  };
  assert.equal(
    bounds(unorderedFallback, {
      typed: typedStats,
      fallback: {
        minValue: Uint8Array.of(0),
        maxValue: Uint8Array.of(1),
        nullCount: 0n,
      },
    }),
    undefined,
  );

  assert.equal(
    bounds(typed, { typed: undefined }),
    undefined,
  );
});

test('skips missing column metadata and caches statistics failures', () => {
  const stats = { minValue: int32(1), maxValue: int32(2), nullCount: 0n };
  const lookup = parquetVariantStatistics(
    {
      columns: [
        {},
        {
          meta_data: {
            path_in_schema: ['typed'],
            type: 'INT32',
            num_values: 1n,
          },
        },
      ],
    },
    [undefined, stats],
    1n,
  );
  assert.equal(lookup('["typed"]', 'INT32'), stats);
  assert.equal(lookup('["typed"]', 'DOUBLE'), undefined);

  let calls = 0;
  const typed = field({ name: 'value', type: 'INT32' });
  const range = parquetVariantRanges([typed], 1n, () => {
    calls++;
    throw new Error('unavailable statistics');
  });
  assert.equal(range(typed.field, 'int'), undefined);
  assert.equal(range(typed.field, 'int'), undefined);
  assert.equal(calls, 1);
});
