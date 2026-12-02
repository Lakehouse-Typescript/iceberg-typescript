import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Encoding, OrcKind, Stream } from '../../dist/orc/schema.js';
import { orcBloomEntries, orcBloomHasher } from
  '../../dist/orc/read/bloom.js';
import { planOrcRowWindows } from
  '../../dist/orc/read/row-groups.js';
import { Proto } from '../../dist/orc/wire.js';
import { OrcProtoWriter } from '../../dist/orc/write/wire.js';

const format = {
  writer: 0,
  writerVersion: 6,
  calendar: 2,
  codec: 0,
  blockSize: 256,
};

function stream(column, kind, key, length) {
  return { column, kind, key, offset: 0, length };
}

function indexBytes(groups, position, statistic = () => undefined) {
  const index = new OrcProtoWriter();
  for (let group = 0; group < groups; group++) {
    const entry = new OrcProtoWriter().packed(1, position(group));
    const value = statistic(group);
    if (value !== undefined) {
      entry.message(2, new OrcProtoWriter().uint(1, value));
    }
    index.message(1, entry);
  }
  return index.finish();
}

function encoding(value = Encoding.Direct) {
  return new Proto(new OrcProtoWriter().uint(1, value).finish());
}

function baseColumns({ kind = OrcKind.Int, groups = 4, codec = 0 } = {}) {
  const index = stream(1, Stream.RowIndex, 18, 128);
  const data = stream(1, Stream.Data, 17, 4096);
  return {
    columns: {
      streams: [data],
      indexes: new Map([[1, index]]),
      blooms: new Map(),
      encodings: [encoding(), encoding()],
      zone: undefined,
      encryption: undefined,
    },
    types: [
      {
        kind: OrcKind.Struct,
        children: [1],
        names: ['value'],
        attrs: new Map(),
      },
      { kind, children: [], names: [], attrs: new Map() },
    ],
    indexBytes: indexBytes(
      groups,
      (group) => {
        if (codec !== 0) {
          return [group * 1024, 5, group];
        }
        return kind === OrcKind.String
          ? [group * 1024, group * 1024 + 512, group]
          : [group * 1024, group];
      },
      (group) => group + 1,
    ),
  };
}

function pruning({ statistics = [1], blooms = [], mightMatchRows } = {}) {
  return {
    predicate: { bloomFieldIds: new Set(blooms) },
    statisticColumns: () => statistics,
    bloomColumns: () => blooms.map((id) => [id, { id, type: 'string' }]),
    mightMatchRows:
      mightMatchRows ?? ((_count, stat) => stat(1)?.number(1) !== 2),
  };
}

async function finishPlan(generator, responses) {
  let next = generator.next();
  const requests = [];
  while (!next.done) {
    requests.push(next.value);
    next = generator.next(responses.get(next.value.key));
  }
  return { result: next.value, requests };
}

test(
  'plans ORC windows from row indexes and skips groups by statistics',
  async () => {
  const fixture = baseColumns();
  const result = await finishPlan(
    planOrcRowWindows(
      pruning(),
      40,
      10,
      fixture.columns,
      fixture.types,
      new Map([[1, true]]),
      format,
    ),
    new Map([[18, fixture.indexBytes]]),
  );

  assert.deepEqual(result.requests.map(({ kind }) => kind), [Stream.RowIndex]);
  assert.deepEqual(
    result.result.map(({ start, end }) => [start, end]),
    [[0, 10], [20, 40]],
  );
  assert.deepEqual(
    result.result.map(({ seek }) => seek.get(17)?.offset),
    [0, 2048],
  );
  assert.equal(result.result[0].seek.get(17).partial, false);
  },
);

test(
  'uses compressed RLE positions when selecting an ORC row window',
  async () => {
  const fixture = baseColumns({ groups: 3, codec: 1 });
  fixture.indexBytes = indexBytes(
    3,
    (group) => [group * 20, group * 3, group],
    (group) => group + 1,
  );
  const result = await finishPlan(
    planOrcRowWindows(
      pruning({ mightMatchRows: (_count, stat) => stat(1)?.number(1) === 2 }),
      30,
      10,
      fixture.columns,
      fixture.types,
      new Map([[1, true]]),
      { ...format, codec: 1 },
    ),
    new Map([[18, fixture.indexBytes]]),
  );

  assert.deepEqual(result.result.map(({ start, end }) => [start, end]), [
    [10, 20],
  ]);
  assert.deepEqual(result.result[0].seek.get(17), {
    offset: 20,
    length: 4076,
    decompressed: 3,
    discard: 1,
    bits: 0,
    partial: false,
  });
  },
);

test('uses ORC bloom filters when row statistics are unavailable', async () => {
  const fixture = baseColumns({ kind: OrcKind.String, groups: 2 });
  const bloom = stream(1, Stream.BloomFilterUtf8, 19, 64);
  fixture.columns.blooms.set(1, [bloom]);
  const bits = (value) =>
    new OrcProtoWriter()
      .uint(1, 1)
      .bytes(3, Buffer.alloc(8, value))
      .finish();
  const blooms = new OrcProtoWriter()
    .bytes(1, bits(0))
    .bytes(1, bits(0xff))
    .finish();
  const plan = pruning({
    statistics: [],
    blooms: [1],
    mightMatchRows: (_count, _stat, mightContain) =>
      mightContain?.(1, 'string', 'wanted') ?? true,
  });
  const result = await finishPlan(
    planOrcRowWindows(
      plan,
      20,
      10,
      fixture.columns,
      fixture.types,
      new Map([[1, true]]),
      format,
    ),
    new Map([[19, blooms], [18, fixture.indexBytes]]),
  );

  assert.deepEqual(result.requests.map(({ kind }) => kind), [
    Stream.BloomFilterUtf8,
    Stream.RowIndex,
  ]);
  assert.deepEqual(result.result.map(({ start, end }) => [start, end]), [
    [10, 20],
  ]);
});

test(
  'falls back safely for unusable ORC indexes and malformed blooms',
  async () => {
  const fixture = baseColumns({ groups: 2 });
  const plan = planOrcRowWindows(
    pruning({ mightMatchRows: () => true }),
    20,
    10,
    fixture.columns,
    fixture.types,
    new Map([[1, true]]),
    format,
  );
  const result = await finishPlan(plan, new Map([[18, Buffer.from([0])]]));

  assert.equal(result.result, undefined);
  assert.deepEqual(orcBloomEntries(Buffer.alloc(0), Stream.BloomFilter, 1,
    () => 0n), []);
  const malformed = new OrcProtoWriter()
    .bytes(1, new OrcProtoWriter().uint(1, 0).finish())
    .finish();
  assert.deepEqual(
    orcBloomEntries(malformed, Stream.BloomFilterUtf8, 1, () => 0n),
    [undefined],
  );
  },
);

test('creates compatible and conservative ORC bloom hashers', () => {
  const value = new Proto(Buffer.alloc(0));
  const integer = orcBloomHasher(
    { kind: OrcKind.Int, children: [], names: [], attrs: new Map() },
    'int',
    Stream.BloomFilter,
    value,
    format,
    undefined,
  );
  assert.equal(typeof integer('int', 42n), 'bigint');
  assert.equal(integer('int', 'not an integer'), undefined);

  const string = orcBloomHasher(
    { kind: OrcKind.String, children: [], names: [], attrs: new Map() },
    'string',
    Stream.BloomFilterUtf8,
    value,
    format,
    undefined,
  );
  assert.equal(typeof string('string', 'Köln'), 'bigint');
  assert.equal(string('string', 42), undefined);
  assert.equal(
    orcBloomHasher(
      { kind: OrcKind.String, children: [], names: [], attrs: new Map() },
      'string',
      Stream.BloomFilter,
      value,
      format,
      undefined,
    ),
    undefined,
  );

  const float = orcBloomHasher(
    { kind: OrcKind.Float, children: [], names: [], attrs: new Map() },
    'float',
    Stream.BloomFilter,
    value,
    format,
    undefined,
  );
  assert.equal(typeof float('float', 1.5), 'bigint');
  assert.equal(float('float', Number.NaN), undefined);
  assert.equal(
    orcBloomHasher(
      { kind: OrcKind.Float, children: [], names: [], attrs: new Map() },
      'float',
      Stream.BloomFilter,
      value,
      { ...format, writer: 1 },
      undefined,
    ),
    undefined,
  );

  const date = orcBloomHasher(
    { kind: OrcKind.Date, children: [], names: [], attrs: new Map() },
    'date',
    Stream.BloomFilter,
    value,
    format,
    undefined,
  );
  assert.equal(typeof date('date', 1), 'bigint');
  assert.equal(date('date', 'invalid'), undefined);

  const binary = orcBloomHasher(
    { kind: OrcKind.Binary, children: [], names: [], attrs: new Map() },
    'binary',
    Stream.BloomFilter,
    value,
    format,
    undefined,
  );
  assert.equal(typeof binary('binary', Buffer.from([1, 2])), 'bigint');
  assert.throws(() => binary('binary', 'text'), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.equal(
    orcBloomHasher(
      { kind: OrcKind.Struct, children: [], names: [], attrs: new Map() },
      'string',
      Stream.BloomFilter,
      value,
      format,
      undefined,
    ),
    undefined,
  );
});
