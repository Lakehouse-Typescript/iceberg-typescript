import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeSingleValue } from '../../dist/metrics/bounds-values.js';
import { Calendar, OrcKind } from '../../dist/orc/schema.js';
import { OrcStripePruning } from '../../dist/orc/read/statistics.js';
import { OrcProtoWriter } from '../../dist/orc/write/wire.js';

class FakeProto {
  constructor({ present = [], integers = {}, repeated = {}, doubles = {},
    texts = {}, messages = {} } = {}) {
    this.present = new Set(present);
    this.integers = integers;
    this.repeated = repeated;
    this.doubles = doubles;
    this.texts = texts;
    this.nested = messages;
  }

  has(field) {
    return this.present.has(field);
  }

  uint(field) {
    return this.integers[field] ?? 0n;
  }

  uints(field) {
    return this.repeated[field] ?? [];
  }

  number(field, fallback = 0) {
    return Number(this.integers[field] ?? BigInt(fallback));
  }

  double(field) {
    return this.doubles[field];
  }

  text(field) {
    return this.texts[field];
  }

  messages(field) {
    return this.nested[field] ?? [];
  }
}

const zigzag = (value) => value < 0n ? -2n * value - 1n : 2n * value;
const signedValues = (lower, upper) => new FakeProto({
  present: [1, 2],
  integers: { 1: zigzag(lower), 2: zigzag(upper) },
});
const column = (kind, fieldId, extra = {}) => ({
  kind,
  children: [],
  names: [],
  attrs: new Map(),
  ...(fieldId !== undefined && { fieldId }),
  ...extra,
});

const fields = [
  { id: 1, name: 'enabled', type: 'boolean', required: false },
  { id: 2, name: 'count', type: 'long', required: false },
  { id: 3, name: 'ratio', type: 'float', required: false },
  { id: 4, name: 'label', type: 'string', required: false },
  { id: 5, name: 'amount', type: 'decimal(20,2)', required: false },
  { id: 6, name: 'day', type: 'date', required: false },
  { id: 7, name: 'moment', type: 'timestamptz_ns', required: false },
  { id: 8, name: 'small_amount', type: 'decimal(10,2)', required: false },
  { id: 9, name: 'overflow', type: 'int', required: false },
  { id: 10, name: 'has_null', type: 'long', required: false },
  { id: 11, name: 'bad_bounds', type: 'long', required: false },
];
const schema = { type: 'struct', 'schema-id': 0, fields };
const types = [
  column(OrcKind.Struct, undefined, {
    children: fields.map((field) => field.id),
  }),
  column(OrcKind.Boolean, 1),
  column(OrcKind.Long, 2),
  column(OrcKind.Float, 3),
  column(OrcKind.String, 4),
  column(OrcKind.Decimal, 5, { precision: 20, scale: 2 }),
  column(OrcKind.Date, 6),
  column(OrcKind.TimestampInstant, 7),
  column(OrcKind.Decimal, 8, { precision: 10, scale: 2 }),
  column(OrcKind.Int, 9),
  column(OrcKind.Long, 10),
  column(OrcKind.Long, 11),
];

function pruningHarness() {
  let observed;
  const predicate = {
    fieldIds: new Set(fields.map((field) => field.id)),
    bloomFieldIds: new Set([2, 4]),
    mightMatch(metrics) {
      observed = metrics;
      return true;
    },
    onSkip() {},
  };
  const pruning = new OrcStripePruning(
    types,
    schema,
    predicate,
    undefined,
    {
      codec: 0,
      blockSize: 1024,
      calendar: Calendar.ProlepticGregorian,
      writer: 0,
      writerVersion: 6,
    },
    1,
    undefined,
  );
  return { pruning, metrics: () => observed };
}

function singleMetric(kind, typeName, options = {}) {
  const {
    count = 3n,
    rows = 3n,
    nulls = 0n,
    messages = {},
    format = {},
    extra = {},
    statsPresent = true,
    customStats,
    identity,
    rootKind = OrcKind.Struct,
    rootChildren = [1],
  } = options;
  const field = { id: 1, name: 'value', type: typeName, required: false };
  const predicate = {
    fieldIds: new Set([1]),
    bloomFieldIds: new Set([1]),
    mightMatch(metrics) {
      this.result = metrics;
      return true;
    },
    onSkip() {},
  };
  const pruning = new OrcStripePruning(
    [
      column(rootKind, undefined, { children: rootChildren }),
      column(kind, 1, extra),
    ],
    { type: 'struct', 'schema-id': 0, fields: [field] },
    predicate,
    identity,
    {
      codec: 0,
      blockSize: 1024,
      calendar: Calendar.ProlepticGregorian,
      writer: 1,
      writerVersion: 1,
      ...format,
    },
    1,
    undefined,
  );
  const stats = customStats ?? (statsPresent
    ? new FakeProto({
        present: [1],
        integers: { 1: BigInt(count), 10: BigInt(nulls) },
        messages,
      })
    : undefined);
  pruning.mightMatchRows(BigInt(rows), () => stats);
  return predicate.result;
}

function decodedBound(type, metrics, side) {
  const bound = metrics[`${side}Bounds`].get(1);
  return bound === undefined ? undefined : decodeSingleValue(type, bound);
}

test('ORC stripe metrics decode typed bounds and reject invalid statistics', () => {
  const { pruning, metrics } = pruningHarness();
  const count = (value, nulls, messages = {}) => new FakeProto({
    present: [1],
    integers: { 1: BigInt(value), 10: BigInt(nulls) },
    messages,
  });
  const stats = new Map([
    [1, count(3, 0, {
      5: [new FakeProto({ repeated: { 1: [2] } })],
    })],
    [2, count(2, 0, { 2: [signedValues(-5n, 10n)] })],
    [3, count(3, 0, { 3: [new FakeProto({
      doubles: { 1: -0.1, 2: 0.2, 3: 1 },
    })] })],
    [4, count(3, 0, { 4: [new FakeProto({
      texts: { 4: 'alpha', 5: 'zulu' },
    })] })],
    [5, count(3, 0, { 6: [new FakeProto({
      texts: { 1: '-1.25', 2: '9.75' },
    })] })],
    [6, count(3, 0, { 7: [signedValues(-2n, 4n)] })],
    [7, count(3, 0, { 9: [new FakeProto({
      present: [3, 4],
      integers: { 3: zigzag(-1n), 4: zigzag(2n) },
    })] })],
    [8, count(3, 0, { 6: [new FakeProto({
      texts: { 1: '1.00', 2: '3.00' },
    })] })],
    [9, count(4, 0, { 2: [signedValues(1n, 3n)] })],
    [10, count(3, 1, { 2: [signedValues(1n, 3n)] })],
    [11, count(3, 0, { 2: [signedValues(20n, 10n)] })],
  ]);
  const bloom = () => true;

  assert.equal(pruning.mightMatchRows(3n, (id) => stats.get(id), bloom), true);
  const result = metrics();
  assert.equal(result.mightContain, bloom);
  assert.equal(result.valueCounts.get(2), 3n);
  assert.equal(result.nullCounts.get(2), 1n);
  assert.equal(decodeSingleValue('boolean', result.lowerBounds.get(1)), false);
  assert.equal(decodeSingleValue('boolean', result.upperBounds.get(1)), true);
  assert.equal(decodeSingleValue('long', result.lowerBounds.get(2)), -5n);
  assert.equal(
    decodeSingleValue('float', result.lowerBounds.get(3)),
    Math.fround(-0.1),
  );
  assert.equal(decodeSingleValue('string', result.upperBounds.get(4)), 'zulu');
  assert.equal(
    decodeSingleValue('decimal(20,2)', result.lowerBounds.get(5)), '-1.25',
  );
  assert.equal(decodeSingleValue('date', result.upperBounds.get(6)), 4);
  assert.equal(
    decodeSingleValue('timestamptz_ns', result.lowerBounds.get(7)),
    -1_000_000n,
  );
  assert.equal(result.lowerBounds.has(8), false);
  assert.equal(result.valueCounts.has(9), false);
  assert.equal(result.valueCounts.has(10), false);
  assert.equal(result.lowerBounds.has(11), false);
});

test('ORC pruning selects public and encrypted stripe statistics', () => {
  const predicate = {
    fieldIds: new Set([1, 2]),
    bloomFieldIds: new Set([1, 2]),
    mightMatch(metrics) {
      this.metrics = metrics;
      return true;
    },
    onSkip() {},
  };
  const twoColumnTypes = [
    column(OrcKind.Struct, undefined, { children: [1, 2] }),
    column(OrcKind.Long, 1),
    column(OrcKind.Long, 2),
  ];
  const twoColumnSchema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'first', type: 'long', required: false },
      { id: 2, name: 'second', type: 'long', required: false },
    ],
  };
  const format = {
    codec: 0,
    blockSize: 1024,
    calendar: Calendar.ProlepticGregorian,
    writer: 1,
    writerVersion: 1,
  };
  const pruning = new OrcStripePruning(
    twoColumnTypes,
    twoColumnSchema,
    predicate,
    undefined,
    format,
    1,
    { variants: [{ root: 1, last: 1 }] },
  );
  const keys = { columns: new Map([[1, 7]]) };
  const range = { offset: 4, length: 16 };
  const ranges = new Map([[7, new Map([[1, range]])]]);

  assert.equal(pruning.usesPublicStatistics, true);
  assert.equal(pruning.usesEncryptedStatistics, true);
  assert.deepEqual([...pruning.statisticColumns(undefined)], [2]);
  assert.deepEqual([...pruning.statisticColumns(keys)], [1, 2]);
  assert.deepEqual([...pruning.bloomColumns(keys)].map(([id]) => id), [1, 2]);
  assert.deepEqual([...pruning.encryptedReads(keys, ranges)], [
    { variant: 7, column: 1, range },
  ]);

  pruning.setEncryptedStatistics(7, 1);
  assert.deepEqual([...pruning.encryptedReads(keys, ranges)], []);
  const encryptedColumn = new OrcProtoWriter().uint(1, 2).finish();
  const encryptedStripe = new OrcProtoWriter()
    .bytes(1, encryptedColumn)
    .finish();
  pruning.setEncryptedStatistics(7, 1, encryptedStripe);
  assert.deepEqual([...pruning.encryptedReads(keys, ranges)], []);
  assert.equal(pruning.mightMatch(0, 3n, keys), true);
  assert.equal(predicate.metrics.valueCounts.get(1), 3n);

  const publicColumn = new OrcProtoWriter().uint(1, 3).finish();
  const publicStripe = new OrcProtoWriter()
    .bytes(1, Buffer.alloc(0))
    .bytes(1, publicColumn)
    .bytes(1, publicColumn)
    .finish();
  const publicFile = new OrcProtoWriter().bytes(1, publicStripe).finish();
  const publicPruning = new OrcStripePruning(
    twoColumnTypes,
    twoColumnSchema,
    predicate,
    undefined,
    format,
    1,
    undefined,
  );
  publicPruning.setPublicStatistics(publicFile);
  assert.equal(publicPruning.mightMatch(0, 3n, undefined), true);
  assert.equal(predicate.metrics.valueCounts.get(1), 3n);

  const malformedStripe = Buffer.from([0]);
  publicPruning.setPublicStatistics(
    new OrcProtoWriter().bytes(1, malformedStripe).finish(),
  );
  assert.equal(publicPruning.mightMatch(0, 3n, undefined), true);
  assert.equal(predicate.metrics.valueCounts.size, 0);
});

test('ORC pruning recurses through structs and hides unkeyed encrypted stats', () => {
  const nestedFields = [
    {
      id: 1,
      name: 'details',
      type: {
        type: 'struct',
        fields: [{ id: 2, name: 'count', type: 'long', required: false }],
      },
      required: false,
    },
    {
      id: 3,
      name: 'bytes',
      type: { type: 'fixed', length: 2 },
      required: false,
    },
  ];
  const nestedTypes = [
    column(OrcKind.Struct, undefined, { children: [1, 3] }),
    column(OrcKind.Struct, 1, { children: [2] }),
    column(OrcKind.Long, 2),
    column(OrcKind.Binary, 3),
  ];
  const predicate = {
    fieldIds: new Set([1, 2, 3]),
    bloomFieldIds: new Set([2, 3]),
    mightMatch(metrics) {
      this.metrics = metrics;
      return true;
    },
    onSkip() {},
  };
  const pruning = new OrcStripePruning(
    nestedTypes,
    { type: 'struct', 'schema-id': 0, fields: nestedFields },
    predicate,
    undefined,
    {
      codec: 0,
      blockSize: 1024,
      calendar: Calendar.ProlepticGregorian,
      writer: 1,
      writerVersion: 1,
    },
    1,
    { variants: [{ root: 1, last: 1 }] },
  );
  const nestedStats = new FakeProto({
    present: [1],
    integers: { 1: 1n },
    messages: { 2: [signedValues(-2n, 4n)] },
  });

  assert.equal(
    pruning.mightMatchRows(1n, (id) => id === 2 ? nestedStats : undefined),
    true,
  );
  assert.equal(predicate.metrics.valueCounts.get(2), 1n);
  assert.equal(pruning.mightMatch(0, 1n, undefined), true);
});

test('ORC pruning skips absent, out-of-range, and malformed metric bounds', () => {
  const missingCount = singleMetric(OrcKind.Long, 'long', {
    statsPresent: false,
  });
  assert.equal(missingCount.valueCounts.size, 0);
  assert.equal(
    singleMetric(OrcKind.Long, 'long', { count: 4n }).valueCounts.size,
    0,
  );
  assert.equal(
    singleMetric(OrcKind.Long, 'long', {
      count: 3n,
      rows: 3n,
      nulls: 1n,
    }).valueCounts.size,
    0,
  );
  assert.equal(
    singleMetric(OrcKind.Long, 'long', {
      count: 0n,
      messages: { 2: [signedValues(-1n, 1n)] },
    }).lowerBounds.size,
    0,
  );

  const noType = singleMetric(OrcKind.Long, 'unknown', {
    messages: { 2: [signedValues(-1n, 1n)] },
  });
  assert.equal(noType.lowerBounds.size, 0);

  const booleanMissing = singleMetric(OrcKind.Boolean, 'boolean');
  assert.equal(booleanMissing.lowerBounds.size, 0);
  const booleanTooMany = singleMetric(OrcKind.Boolean, 'boolean', {
    messages: { 5: [new FakeProto({ repeated: { 1: [4] } })] },
  });
  assert.equal(booleanTooMany.upperBounds.size, 0);
  const booleanZero = singleMetric(OrcKind.Boolean, 'boolean', {
    messages: { 5: [new FakeProto({ repeated: { 1: [0] } })] },
  });
  assert.equal(decodedBound('boolean', booleanZero, 'lower'), false);
  assert.equal(decodedBound('boolean', booleanZero, 'upper'), false);
  const booleanSome = singleMetric(OrcKind.Boolean, 'boolean', {
    messages: { 5: [new FakeProto({ repeated: { 1: [1] } })] },
  });
  assert.equal(decodedBound('boolean', booleanSome, 'lower'), false);
  assert.equal(decodedBound('boolean', booleanSome, 'upper'), true);
  const booleanAll = singleMetric(OrcKind.Boolean, 'boolean', {
    messages: { 5: [new FakeProto({ repeated: { 1: [3] } })] },
  });
  assert.equal(decodedBound('boolean', booleanAll, 'lower'), true);
  assert.equal(decodedBound('boolean', booleanAll, 'upper'), true);

  const noIntegerStats = singleMetric(OrcKind.Int, 'int');
  assert.equal(noIntegerStats.lowerBounds.size, 0);
  assert.equal(
    singleMetric(OrcKind.Int, 'boolean', {
      messages: { 2: [signedValues(-1n, 1n)] },
    }).lowerBounds.size,
    0,
  );
});

test('ORC pruning applies float, string, decimal, date, and instant rules', () => {
  const noFloatStats = singleMetric(OrcKind.Double, 'double');
  assert.equal(noFloatStats.lowerBounds.size, 0);
  const nanFloatStats = singleMetric(OrcKind.Double, 'double', {
    messages: { 3: [new FakeProto({ doubles: { 1: NaN, 2: 1, 3: 0 } })] },
  });
  assert.equal(nanFloatStats.upperBounds.size, 0);
  const zeroFloat = singleMetric(OrcKind.Float, 'float', {
    messages: { 3: [new FakeProto({ doubles: { 1: -0, 2: 0, 3: 1 } })] },
  });
  assert.equal(
    Object.is(decodedBound('float', zeroFloat, 'lower'), -0),
    true,
  );
  assert.equal(decodedBound('float', zeroFloat, 'upper'), 0);

  const noStringStats = singleMetric(OrcKind.String, 'string');
  assert.equal(noStringStats.lowerBounds.size, 0);
  const primaryStringFields = singleMetric(OrcKind.String, 'string', {
    messages: { 4: [new FakeProto({ texts: { 1: 'a', 2: 'z' } })] },
  });
  assert.equal(decodedBound('string', primaryStringFields, 'lower'), 'a');
  assert.equal(decodedBound('string', primaryStringFields, 'upper'), 'z');
  assert.equal(
    singleMetric(OrcKind.String, 'binary', {
      messages: { 4: [new FakeProto({ texts: { 1: 'a', 2: 'z' } })] },
    }).lowerBounds.size,
    0,
  );

  const missingDecimal = singleMetric(OrcKind.Decimal, 'decimal(10,2)', {
    extra: { precision: 10, scale: 2 },
  });
  assert.equal(missingDecimal.lowerBounds.size, 0);
  const javaShortDecimal = singleMetric(OrcKind.Decimal, 'decimal(10,2)', {
    extra: { scale: 2 },
    format: { writer: 0, writerVersion: 6 },
    messages: { 6: [new FakeProto({ texts: { 1: '1.00', 2: '2.00' } })] },
  });
  assert.equal(javaShortDecimal.lowerBounds.size, 0);
  const wideJavaDecimal = singleMetric(OrcKind.Decimal, 'decimal(20,2)', {
    extra: { precision: 20, scale: 2 },
    format: { writer: 0, writerVersion: 6 },
    messages: { 6: [new FakeProto({ texts: { 1: '1.00', 2: '2.00' } })] },
  });
  assert.equal(decodedBound('decimal(20,2)', wideJavaDecimal, 'lower'), '1.00');

  const partialDate = singleMetric(OrcKind.Date, 'date', {
    messages: { 7: [new FakeProto({
      present: [2],
      integers: { 2: zigzag(4n) },
    })] },
  });
  assert.equal(decodedBound('date', partialDate, 'lower'), undefined);
  assert.equal(decodedBound('date', partialDate, 'upper'), 4);
  const wideDate = singleMetric(OrcKind.Date, 'date', {
    messages: { 7: [signedValues(0x80000000n, 4n)] },
  });
  assert.equal(wideDate.lowerBounds.has(1), false);
  assert.equal(decodedBound('date', wideDate, 'upper'), 4);

  const instantValues = new FakeProto({
    present: [4, 6],
    integers: { 4: zigzag(0n), 6: 1n },
  });
  const partialInstant = singleMetric(
    OrcKind.TimestampInstant,
    'timestamptz_ns',
    { messages: { 9: [instantValues] } },
  );
  assert.equal(partialInstant.lowerBounds.has(1), false);
  assert.equal(decodedBound('timestamptz_ns', partialInstant, 'upper'), 0n);

  const invalidInstant = singleMetric(
    OrcKind.TimestampInstant,
    'timestamptz',
    {
      messages: { 9: [new FakeProto({
        present: [3, 4, 5, 6],
        integers: { 3: zigzag(0n), 4: zigzag(0n), 5: 0n, 6: 1_000_000n },
      })] },
    },
  );
  assert.equal(invalidInstant.lowerBounds.size, 0);

  const hybridInstant = singleMetric(
    OrcKind.TimestampInstant,
    'timestamptz_ns',
    {
      format: { calendar: Calendar.JulianGregorian },
      messages: { 9: [new FakeProto({
        present: [3, 4],
        integers: {
          3: zigzag(-20_000_000_000_000n),
          4: zigzag(0n),
        },
      })] },
    },
  );
  assert.equal(hybridInstant.lowerBounds.size, 0);
});

test('ORC pruning handles mismatched types, legacy writers, and sparse bounds', () => {
  const signedBounds = { 2: [signedValues(-2n, 5n)] };
  for (const kind of [OrcKind.Byte, OrcKind.Short]) {
    assert.equal(
      decodedBound(
        'int',
        singleMetric(kind, 'int', { messages: signedBounds }),
        'lower',
      ),
      -2,
    );
  }

  const mismatchedTypes = [
    [
      OrcKind.Float,
      'long',
      { 3: [new FakeProto({ doubles: { 1: 1, 2: 2, 3: 1 } })] },
    ],
    [
      OrcKind.Decimal,
      'string',
      { 6: [new FakeProto({ texts: { 1: 'a', 2: 'z' } })] },
    ],
    [OrcKind.TimestampInstant, 'long', { 9: [new FakeProto()] }],
    [OrcKind.Date, 'long', { 7: [signedValues(1n, 2n)] }],
    [
      OrcKind.Boolean,
      'string',
      { 5: [new FakeProto({ repeated: { 1: [1] } })] },
    ],
  ];
  for (const [kind, typeName, messages] of mismatchedTypes) {
    assert.equal(
      singleMetric(kind, typeName, { messages }).lowerBounds.size,
      0,
    );
  }

  const unknownType = singleMetric(OrcKind.Long, 'unknown', {
    identity: new Set([1]),
    messages: signedBounds,
  });
  assert.equal(unknownType.valueCounts.size, 0);
  assert.equal(
    singleMetric(OrcKind.Long, 'long', {
      rootKind: OrcKind.Long,
      messages: signedBounds,
    }).valueCounts.size,
    0,
  );
  assert.equal(
    singleMetric(OrcKind.Long, 'long', {
      rootChildren: [],
      messages: signedBounds,
    }).valueCounts.size,
    0,
  );

  assert.equal(
    singleMetric(OrcKind.Long, 'long', {
      format: { writer: 0, writerVersion: 0 },
      messages: signedBounds,
    }).valueCounts.size,
    0,
  );
  assert.equal(
    decodedBound(
      'long',
      singleMetric(OrcKind.Long, 'long', {
        format: { writer: 0, writerVersion: 0, ownWriter: true },
        messages: signedBounds,
      }),
      'lower',
    ),
    -2n,
  );

  const partialDateUpper = singleMetric(OrcKind.Date, 'date', {
    messages: { 7: [new FakeProto({
      present: [1],
      integers: { 1: zigzag(0n) },
    })] },
  });
  assert.equal(partialDateUpper.upperBounds.has(1), false);

  const timestamp = singleMetric(OrcKind.Date, 'timestamp', {
    messages: { 7: [signedValues(1n, 2n)] },
  });
  assert.equal(typeof decodedBound('timestamp', timestamp, 'lower'), 'bigint');
  const timestampNs = singleMetric(OrcKind.Date, 'timestamp_ns', {
    messages: { 7: [signedValues(1n, 2n)] },
  });
  assert.equal(
    typeof decodedBound('timestamp_ns', timestampNs, 'upper'),
    'bigint',
  );

  const invalidStats = singleMetric(OrcKind.Long, 'long', {
    customStats: {
      has() {
        return true;
      },
      uint() {
        throw new Error('invalid statistics');
      },
    },
  });
  assert.equal(invalidStats.valueCounts.size, 0);

  const noBloomFields = {
    fieldIds: new Set([1]),
    bloomFieldIds: undefined,
    mightMatch() {
      return true;
    },
    onSkip() {},
  };
  const noBloomPruning = new OrcStripePruning(
    [
      column(OrcKind.Struct, undefined, { children: [1] }),
      column(OrcKind.Long, 1),
    ],
    {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'value', type: 'long', required: false }],
    },
    noBloomFields,
    undefined,
    {
      codec: 0,
      blockSize: 1024,
      calendar: Calendar.ProlepticGregorian,
      writer: 1,
      writerVersion: 1,
    },
    1,
    undefined,
  );
  assert.deepEqual([...noBloomPruning.bloomColumns(undefined)], []);
});
