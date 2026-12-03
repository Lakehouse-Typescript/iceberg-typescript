import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  Calendar, Encoding, OrcKind, Stream,
} from '../../dist/orc/schema.js';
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

test('plans every supported ORC row-index position layout', async () => {
  const cases = [
    { kind: OrcKind.Boolean, streams: [Stream.Data], width: 6 },
    { kind: OrcKind.Byte, streams: [Stream.Data], width: 5 },
    { kind: OrcKind.Short, streams: [Stream.Data], width: 5 },
    { kind: OrcKind.Int, streams: [Stream.Data], width: 5 },
    { kind: OrcKind.Long, streams: [Stream.Data], width: 5 },
    { kind: OrcKind.Date, streams: [Stream.Data], width: 5 },
    { kind: OrcKind.Float, streams: [Stream.Data], width: 4 },
    { kind: OrcKind.Double, streams: [Stream.Data], width: 4 },
    {
      kind: OrcKind.String,
      streams: [Stream.Data, Stream.Length],
      width: 6,
    },
    {
      kind: OrcKind.String,
      encoding: Encoding.Dictionary,
      streams: [Stream.Data, Stream.DictionaryData, Stream.Length],
      width: 5,
    },
    {
      kind: OrcKind.String,
      encoding: Encoding.DictionaryV2,
      streams: [Stream.Data, Stream.DictionaryData, Stream.Length],
      width: 5,
    },
    { kind: OrcKind.Varchar, streams: [Stream.Data, Stream.Length], width: 6 },
    { kind: OrcKind.Char, streams: [Stream.Data, Stream.Length], width: 6 },
    { kind: OrcKind.Binary, streams: [Stream.Data, Stream.Length], width: 6 },
    {
      kind: OrcKind.Geography,
      streams: [Stream.Data, Stream.Length],
      width: 6,
    },
    { kind: OrcKind.Geometry, streams: [Stream.Data, Stream.Length], width: 6 },
    {
      kind: OrcKind.Decimal,
      streams: [Stream.Data, Stream.Secondary],
      width: 6,
    },
    {
      kind: OrcKind.Timestamp,
      streams: [Stream.Data, Stream.Secondary],
      width: 7,
    },
    {
      kind: OrcKind.TimestampInstant,
      streams: [Stream.Data, Stream.Secondary],
      width: 7,
    },
    { kind: OrcKind.List, streams: [Stream.Length], width: 5 },
    { kind: OrcKind.Map, streams: [Stream.Length], width: 5 },
    { kind: OrcKind.Struct, streams: [], width: 3 },
  ];

  for (const { kind, encoding: encodingValue, streams, width } of cases) {
    const rowIndex = stream(1, Stream.RowIndex, 18, 128);
    const columnStreams = [Stream.Present, ...streams].map((streamKind, i) =>
      stream(1, streamKind, 20 + i, 4096)
    );
    const bytes = indexBytes(2, () => Array(width).fill(0), (group) =>
      group + 1
    );
    const columns = {
      streams: columnStreams,
      indexes: new Map([[1, rowIndex]]),
      blooms: new Map(),
      encodings: [encoding(), encoding(encodingValue)],
      zone: undefined,
      encryption: undefined,
    };
    const types = [
      {
        kind: OrcKind.Struct,
        children: [1],
        names: ['value'],
        attrs: new Map(),
      },
      { kind, children: [], names: [], attrs: new Map() },
    ];
    const result = await finishPlan(
      planOrcRowWindows(
        pruning(), 20, 10, columns, types, new Map([[1, true]]), format,
      ),
      new Map([[18, bytes]]),
    );
    assert.deepEqual(
      result.result.map(({ start, end }) => [start, end]),
      [[0, 10]],
      `row-index layout for ORC kind ${kind}`,
    );
  }
});

test('uses omitted initial positions and rejects invalid ORC indexes', async () => {
  const fixture = baseColumns({ groups: 2 });
  async function plan(bytes, columns = fixture.columns, types = fixture.types,
    options = format) {
    const { result } = await finishPlan(
      planOrcRowWindows(
        pruning(), 20, 10, columns, types, new Map([[1, true]]), options,
      ),
      new Map([[18, bytes]]),
    );
    return result;
  }

  const omitted = indexBytes(
    2,
    (group) => group === 0 ? [] : [0, 0],
    (group) => group + 1,
  );
  assert.deepEqual(
    (await plan(omitted)).map(({ start, end }) => [start, end]),
    [[0, 10]],
  );

  for (const positions of [
    (group) => group === 0 ? [1, 0] : [0, 0],
    (group) => group === 0 ? [0] : [0, 0],
    (group) => group === 0 ? [4096, 0] : [0, 0],
    (group) => group === 0 ? [0, 0] : [0, 0].map((_, i) => i ? 0 : 4097),
    (group) => group === 0 ? [4096, 1] : [4096, 0],
  ]) {
    assert.equal(await plan(indexBytes(2, positions, (group) => group + 1)),
      undefined);
  }

  const unsupported = baseColumns({ groups: 2 });
  unsupported.columns.streams.push(
    stream(1, Stream.BloomFilter, 23, 64),
  );
  assert.equal(await plan(
    indexBytes(2, () => [0, 0], (group) => group + 1),
    unsupported.columns,
  ), undefined);

  const union = baseColumns({ groups: 2 });
  union.types[1] = { ...union.types[1], kind: OrcKind.Union };
  assert.equal(await plan(
    indexBytes(2, () => [0, 0], (group) => group + 1),
    union.columns,
    union.types,
  ), undefined);

  const missingEncoding = baseColumns({ groups: 2 });
  missingEncoding.columns.encodings[1] = undefined;
  assert.equal(await plan(
    indexBytes(2, () => [0, 0], (group) => group + 1),
    missingEncoding.columns,
  ), undefined);

  const compressed = baseColumns({ groups: 2, codec: 1 });
  const compressedIndex = indexBytes(
    2,
    (group) => group === 0 ? [0, format.blockSize + 1, 0] : [1024, 0, 0],
    (group) => group + 1,
  );
  assert.equal(await plan(
    compressedIndex,
    compressed.columns,
    compressed.types,
    { ...format, codec: 1 },
  ), undefined);
});

test('returns no ORC windows when row-group blooms reject every row', async () => {
  const fixture = baseColumns({ kind: OrcKind.String, groups: 2 });
  const bloom = stream(1, Stream.BloomFilterUtf8, 19, 64);
  fixture.columns.blooms.set(1, [bloom]);
  const bloomBytes = new OrcProtoWriter()
    .bytes(1, new OrcProtoWriter()
      .uint(1, 1)
      .bytes(3, Buffer.alloc(8))
      .finish())
    .bytes(1, new OrcProtoWriter()
      .uint(1, 1)
      .bytes(3, Buffer.alloc(8))
      .finish())
    .finish();
  const plan = pruning({
    statistics: [],
    blooms: [1],
    mightMatchRows: (_count, _stat, mightContain) =>
      mightContain ? mightContain(1, 'string', 'wanted') : true,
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
    new Map([[19, bloomBytes]]),
  );
  assert.deepEqual(result.requests.map(({ kind }) => kind), [
    Stream.BloomFilterUtf8,
  ]);
  assert.deepEqual(result.result, []);

  const missing = await finishPlan(
    planOrcRowWindows(
      plan,
      20,
      10,
      fixture.columns,
      fixture.types,
      new Map([[1, true]]),
      format,
    ),
    new Map(),
  );
  assert.equal(missing.result, undefined);
});

test('handles ORC index boundary cases and complete row selection', async () => {
  const missing = baseColumns({ groups: 2 });
  missing.columns.indexes.delete(1);
  const missingResult = await finishPlan(
    planOrcRowWindows(
      pruning(), 20, 10, missing.columns, missing.types,
      new Map([[1, true]]), format,
    ),
    new Map(),
  );
  assert.equal(missingResult.result, undefined);
  assert.deepEqual(missingResult.requests, []);

  const small = baseColumns({ groups: 1 });
  const smallResult = await finishPlan(
    planOrcRowWindows(
      pruning(), 10, 10, small.columns, small.types,
      new Map([[1, true]]), format,
    ),
    new Map([[18, small.indexBytes]]),
  );
  assert.equal(smallResult.result, undefined);
  assert.deepEqual(smallResult.requests, []);

  const smallWithBloom = baseColumns({ groups: 1 });
  smallWithBloom.columns.blooms.set(1, [
    stream(1, Stream.BloomFilterUtf8, 19, 64),
  ]);
  const noBloomPredicate = await finishPlan(
    planOrcRowWindows(
      pruning({ blooms: [] }), 10, 10, smallWithBloom.columns,
      smallWithBloom.types, new Map([[1, true]]), format,
    ),
    new Map(),
  );
  assert.equal(noBloomPredicate.result, undefined);

  const all = baseColumns({ groups: 2 });
  const allResult = await finishPlan(
    planOrcRowWindows(
      pruning({ mightMatchRows: () => true }),
      20,
      10,
      all.columns,
      all.types,
      new Map([[1, true]]),
      format,
    ),
    new Map([[18, all.indexBytes]]),
  );
  assert.equal(allResult.result, undefined);

  const none = await finishPlan(
    planOrcRowWindows(
      pruning({ mightMatchRows: () => false }),
      20,
      10,
      all.columns,
      all.types,
      new Map([[1, true]]),
      format,
    ),
    new Map([[18, all.indexBytes]]),
  );
  assert.deepEqual(none.result, []);

  const noSeek = await finishPlan(
    planOrcRowWindows(
      pruning({
        mightMatchRows: (_count, stat) => stat(1)?.number(1) === 2,
      }),
      20,
      10,
      all.columns,
      all.types,
      new Map(),
      format,
    ),
    new Map([[18, all.indexBytes]]),
  );
  assert.deepEqual(
    noSeek.result.map(({ start, end, seek }) => [start, end, seek.size]),
    [[10, 20, 0]],
  );

  const endOfStream = baseColumns({ groups: 3 });
  endOfStream.indexBytes = indexBytes(
    3,
    (group) => [
      [0, 0],
      [4096, 1],
      [4096, 0],
    ][group],
    (group) => group + 1,
  );
  const invalidSeek = await finishPlan(
    planOrcRowWindows(
      pruning({
        mightMatchRows: (_count, stat) => stat(1)?.number(1) === 2,
      }),
      30,
      10,
      endOfStream.columns,
      endOfStream.types,
      new Map([[1, true]]),
      format,
    ),
    new Map([[18, endOfStream.indexBytes]]),
  );
  assert.equal(invalidSeek.result, undefined);

  const bitIndex = baseColumns({ kind: OrcKind.Boolean, groups: 3 });
  bitIndex.indexBytes = indexBytes(
    3,
    (group) => [[0, 0, 0], [4096, 0, 1], [4096, 0, 0]][group],
    (group) => group + 1,
  );
  const invalidBitSeek = await finishPlan(
    planOrcRowWindows(
      pruning({
        mightMatchRows: (_count, stat) => stat(1)?.number(1) === 2,
      }),
      30,
      10,
      bitIndex.columns,
      bitIndex.types,
      new Map([[1, true]]),
      format,
    ),
    new Map([[18, bitIndex.indexBytes]]),
  );
  assert.equal(invalidBitSeek.result, undefined);

  const missingSeek = {
    columns: {
      streams: [
        stream(1, Stream.Data, 17, 4096),
        stream(2, Stream.Data, 20, 4096),
      ],
      indexes: new Map([[2, stream(2, Stream.RowIndex, 18, 128)]]),
      blooms: new Map(),
      encodings: [encoding(), encoding(), encoding()],
      zone: undefined,
      encryption: undefined,
    },
    types: [
      {
        kind: OrcKind.Struct,
        children: [1, 2],
        names: ['missing', 'stat'],
        attrs: new Map(),
      },
      { kind: OrcKind.Int, children: [], names: [], attrs: new Map() },
      { kind: OrcKind.Int, children: [], names: [], attrs: new Map() },
    ],
  };
  const missingSelectedIndex = await finishPlan(
    planOrcRowWindows(
      pruning({
        statistics: [2],
        mightMatchRows: (_count, stat) => stat(2)?.number(1) === 2,
      }),
      20,
      10,
      missingSeek.columns,
      missingSeek.types,
      new Map([[1, true]]),
      format,
    ),
    new Map([[
      18,
      indexBytes(2, (group) => [group * 1024, group], (g) => g + 1),
    ]]),
  );
  assert.equal(missingSelectedIndex.result, undefined);
});

test('skips unusable ORC bloom filters and tolerates missing row-group blooms',
  async () => {
    const scenarios = [
      {
        name: 'complex predicate field',
        configure(columns, types, plan) {
          plan.bloomColumns = () => [[1, {
            id: 1, type: { type: 'struct', fields: [] },
          }]];
        },
      },
      {
        name: 'missing bloom stream',
        configure(columns) {
          columns.blooms.delete(1);
        },
      },
      {
        name: 'missing ORC type',
        configure(_columns, types) {
          types[1] = undefined;
        },
      },
      {
        name: 'missing column encoding',
        configure(columns) {
          columns.encodings[1] = undefined;
        },
      },
      {
        name: 'empty bloom stream',
        configure(columns) {
          columns.blooms.set(1, [stream(1, Stream.BloomFilterUtf8, 19, 0)]);
        },
      },
      {
        name: 'unsupported bloom field type',
        configure(_columns, _types, plan) {
          plan.bloomColumns = () => [[1, { id: 1, type: 'int' }]];
        },
      },
    ];

    for (const scenario of scenarios) {
      const fixture = baseColumns({ kind: OrcKind.String, groups: 2 });
      fixture.columns.blooms.set(1, [
        stream(1, Stream.BloomFilterUtf8, 19, 64),
      ]);
      const plan = pruning({ statistics: [], blooms: [1] });
      scenario.configure(fixture.columns, fixture.types, plan);
      const result = await finishPlan(
        planOrcRowWindows(
          plan, 20, 10, fixture.columns, fixture.types,
          new Map([[1, true]]), format,
        ),
        new Map(),
      );
      assert.equal(result.result, undefined, scenario.name);
    }

    const fixture = baseColumns({ kind: OrcKind.String, groups: 2 });
    const bloom = stream(1, Stream.BloomFilterUtf8, 19, 64);
    fixture.columns.blooms.set(1, [bloom]);
    fixture.indexBytes = indexBytes(
      2,
      (group) => group === 0 ? [0, 0, 0] : [1024, 1536, 1],
      (group) => group + 1,
    );
    const plan = pruning({
      statistics: [],
      blooms: [1],
      mightMatchRows: (_count, _stat, mightContain) =>
        mightContain ? mightContain(1, 'string', 'wanted') : true,
    });
    const invalid = new OrcProtoWriter().uint(1, 0).finish();
    const valid = new OrcProtoWriter()
      .uint(1, 1)
      .bytes(3, Buffer.alloc(8))
      .finish();
    const bloomIndex = new OrcProtoWriter()
      .bytes(1, invalid)
      .bytes(1, valid)
      .finish();
    const result = await finishPlan(
      planOrcRowWindows(
        plan, 20, 10, fixture.columns, fixture.types,
        new Map([[1, true]]), format,
      ),
      new Map([[19, bloomIndex], [18, fixture.indexBytes]]),
    );
    assert.deepEqual(
      result.result.map(({ start, end }) => [start, end]),
      [[0, 10]],
    );

    for (const bytes of [undefined, Buffer.of(0)]) {
      const unreadable = await finishPlan(
        planOrcRowWindows(
          pruning({ statistics: [], blooms: [1] }),
          20,
          10,
          fixture.columns,
          fixture.types,
          new Map([[1, true]]),
          format,
        ),
        bytes ? new Map([[19, bytes]]) : new Map(),
      );
      assert.equal(unreadable.result, undefined);
    }
  },
);

test('covers ORC bloom hash compatibility boundaries', () => {
  const type = (kind) => ({
    kind, children: [], names: [], attrs: new Map(),
  });
  const hasher = (orcKind, field, options = {}) => {
    const encoded = options.version
      ? new OrcProtoWriter().uint(3, options.version).finish()
      : Buffer.alloc(0);
    return orcBloomHasher(
      type(orcKind),
      field,
      options.stream ?? Stream.BloomFilter,
      new Proto(encoded),
      {
        ...format,
        writer: options.writer ?? 0,
        writerVersion: options.writerVersion ?? 6,
        calendar: options.calendar ?? Calendar.ProlepticGregorian,
      },
      options.zone,
    );
  };

  for (const [orcKind, field] of [
    [OrcKind.Byte, 'int'],
    [OrcKind.Short, 'long'],
    [OrcKind.Long, 'time'],
  ]) {
    const integer = hasher(orcKind, field);
    assert.equal(typeof integer(field, 42n), 'bigint');
  }
  assert.equal(hasher(OrcKind.Long, 'string'), undefined);

  const double = hasher(OrcKind.Double, 'double');
  assert.equal(typeof double('double', 1.5), 'bigint');
  assert.equal(hasher(OrcKind.Double, 'float'), undefined);

  const uuid = hasher(OrcKind.Binary, 'uuid');
  assert.equal(
    typeof uuid('uuid', '00000000-0000-0000-0000-000000000001'),
    'bigint',
  );
  const fixed = hasher(OrcKind.Binary, 'fixed[4]');
  assert.equal(typeof fixed('fixed[4]', Uint8Array.of(1, 2, 3, 4)), 'bigint');
  assert.equal(hasher(OrcKind.Binary, 'int'), undefined);
  assert.equal(
    hasher(OrcKind.String, 'string', {
      stream: Stream.BloomFilterUtf8, version: 2,
    }),
    undefined,
  );

  for (const field of ['timestamp', 'timestamp_ns']) {
    const date = hasher(OrcKind.Date, field);
    assert.equal(typeof date(field, 0n), 'bigint');
  }
  const ancientDate = hasher(OrcKind.Date, 'date', {
    calendar: Calendar.JulianGregorian,
  });
  assert.equal(ancientDate('date', -141428), undefined);
  assert.equal(hasher(OrcKind.Date, 'int'), undefined);

  const wallTimestamp = hasher(OrcKind.Timestamp, 'timestamp', {
    stream: Stream.BloomFilterUtf8, version: 1, zone: 'Etc/UTC',
  });
  assert.equal(typeof wallTimestamp('timestamp', 1_000n), 'bigint');
  assert.equal(wallTimestamp('timestamp', 1), undefined);
  assert.equal(wallTimestamp('int', 1n), undefined);
  assert.equal(
    hasher(OrcKind.Timestamp, 'int', {
      stream: Stream.BloomFilterUtf8, version: 1, zone: 'UTC',
    }),
    undefined,
  );
  assert.equal(
    hasher(OrcKind.Timestamp, 'timestamp', {
      stream: Stream.BloomFilterUtf8, version: 1, zone: 'Europe/Berlin',
    }),
    undefined,
  );
  assert.equal(
    hasher(OrcKind.Timestamp, 'timestamp', {
      stream: Stream.BloomFilterUtf8, version: 1,
    }),
    undefined,
  );
  assert.equal(
    hasher(OrcKind.Timestamp, 'timestamp', {
      stream: Stream.BloomFilterUtf8, version: 1, writer: 1,
    }),
    undefined,
  );
  assert.equal(
    hasher(OrcKind.Timestamp, 'timestamp', {
      stream: Stream.BloomFilterUtf8, version: 1, writerVersion: 5,
    }),
    undefined,
  );
  assert.equal(
    hasher(OrcKind.Timestamp, 'timestamp', {
      stream: Stream.BloomFilterUtf8, version: 2,
    }),
    undefined,
  );
  const ancientTimestamp = hasher(OrcKind.TimestampInstant, 'timestamptz_ns', {
    stream: Stream.BloomFilterUtf8,
    version: 1,
    calendar: Calendar.JulianGregorian,
  });
  assert.equal(
    ancientTimestamp('timestamptz_ns', -141428n * 86_400_000_000_000n),
    undefined,
  );

  const decimal = hasher(OrcKind.Decimal, 'decimal(12,2)', {
    stream: Stream.BloomFilterUtf8,
  });
  assert.equal(typeof decimal('decimal(12,2)', '1.20'), 'bigint');
  const wholeDecimal = hasher(OrcKind.Decimal, 'decimal(12,0)', {
    stream: Stream.BloomFilterUtf8,
  });
  assert.equal(typeof wholeDecimal('decimal(12,0)', '120'), 'bigint');
  assert.equal(
    hasher(OrcKind.Decimal, 'decimal(12,2)'),
    undefined,
  );
  assert.equal(
    hasher(OrcKind.Decimal, 'decimal(12,2)', {
      stream: Stream.BloomFilterUtf8, writer: 1,
    }),
    undefined,
  );

  const classicEntry = Buffer.concat([
    new OrcProtoWriter().uint(1, 1).finish(),
    Buffer.from([0x11]),
    Buffer.alloc(8, 0xff),
  ]);
  const classicIndex = new OrcProtoWriter()
    .bytes(1, classicEntry)
    .finish();
  const [negative] = orcBloomEntries(
    classicIndex, Stream.BloomFilter, 1, () => -1n,
  );
  assert.equal(negative.mightContain('int', 1), true);

  const utf8Entry = new OrcProtoWriter()
    .uint(1, 1)
    .bytes(3, Buffer.alloc(8))
    .finish();
  const utf8Index = new OrcProtoWriter().bytes(1, utf8Entry).finish();
  const [unknown] = orcBloomEntries(
    utf8Index, Stream.BloomFilterUtf8, 1, () => undefined,
  );
  const [throws] = orcBloomEntries(
    utf8Index, Stream.BloomFilterUtf8, 1, () => {
      throw new Error('unsupported hash input');
    },
  );
  assert.equal(unknown.mightContain('int', 1), true);
  assert.equal(throws.mightContain('int', 1), true);
  assert.deepEqual(
    orcBloomEntries(
      new OrcProtoWriter().bytes(1, Buffer.from([0x0f])).finish(),
      Stream.BloomFilterUtf8,
      1,
      () => 0n,
    ),
    [undefined],
  );
});
