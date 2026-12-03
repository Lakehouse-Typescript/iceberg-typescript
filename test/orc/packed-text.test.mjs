import assert from 'node:assert/strict';
import test from 'node:test';
import { packedText } from '../../dist/orc/read/packed-text.js';
import {
  Encoding,
  OrcKind,
  Stream,
  streamKey,
} from '../../dist/orc/schema.js';
import { orcDictionaryPackBudget } from '../../dist/orc/read/column-cache.js';

function input({
  columnCacheKey,
  data = Buffer.alloc(0),
  dictionaryData = Buffer.alloc(0),
  dictionarySize = 0,
  encryption,
  indexes = [],
  kind = OrcKind.String,
  lengths = [],
  mode = Encoding.Direct,
  present,
  seeks,
} = {}) {
  const streams = new Map();
  if (present !== undefined) {
    streams.set(streamKey(1, Stream.Present), Buffer.alloc(0));
  }
  return {
    tail: {
      encryption,
      types: [
        {
          kind: OrcKind.Struct,
          children: [1],
          names: ['value'],
          attrs: new Map(),
        },
        { kind, children: [], names: [], attrs: new Map() },
      ],
    },
    streams,
    columnCacheKey,
    seeks,
    encoding: () => ({
      number: () => mode,
      uint: () => BigInt(dictionarySize),
    }),
    bits: () => present,
    lengths: () => lengths,
    stream: (_id, stream) => stream === Stream.DictionaryData
      ? dictionaryData
      : data,
    integer: () => indexes,
  };
}

test('packs direct ORC text with nulls, UTF-8 validation, and cache reuse', () => {
  const cached = input({
    columnCacheKey: 'packed-text-direct',
    data: Buffer.from('hí'),
    lengths: [3],
  });
  const text = packedText(cached, 1, 1);
  assert.equal(text, packedText(cached, 1, 1));
  assert.equal(text.nullCount, 0);
  assert.deepEqual([...text.valueOffsets], [0, 3]);
  assert.equal(text.data.toString(), 'hí');
  assert.equal(text.nullBitmap, undefined);

  assert.ok(packedText(input({
    columnCacheKey: 'packed-text-direct-nullable',
    data: Buffer.from('x'),
    lengths: [1],
    present: [true, false],
  }), 1, 2).nullBitmap);

  assert.equal(packedText(input({
    data: Buffer.from('plain'),
    lengths: [5],
  }), 1, 1).data.toString(), 'plain');

  const nullable = packedText(input({
    data: Buffer.from('aé'),
    lengths: [1, 2],
    present: [true, false, true],
  }), 1, 3);
  assert.equal(nullable.nullCount, 1);
  assert.deepEqual([...nullable.valueOffsets], [0, 1, 1, 3]);
  assert.deepEqual([...nullable.nullBitmap], [0b101]);

  const allNull = packedText(input({
    present: [false, false],
  }), 1, 2);
  assert.equal(allNull.nullCount, 2);
  assert.deepEqual([...allNull.valueOffsets], [0, 0, 0]);
  assert.deepEqual([...allNull.nullBitmap], [0]);

  assert.throws(() => packedText(input({
    data: Buffer.from([0xff]),
    lengths: [1],
  }), 1, 1));
  assert.throws(() => packedText(input({
    data: Buffer.from('ab'),
    lengths: [1],
  }), 1, 1), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => packedText(input({
    data: Buffer.from('a'),
    lengths: [2],
  }), 1, 1), { icebergCode: 'CORRUPT_DATA' });
});

test('packs dictionary text, checkpoints presence, and reuses cached data', () => {
  const backing = Buffer.alloc(32);
  backing.write('éx', 8);
  const present = [false, ...Array(255).fill(true)];
  const indexes = Array.from({ length: 255 }, (_, index) => index % 2);
  const dictionaryInput = input({
    columnCacheKey: 'packed-text-dictionary',
    data: Buffer.from('unused'),
    dictionaryData: backing.subarray(8, 11),
    dictionarySize: 2,
    indexes,
    lengths: [2, 1],
    mode: Encoding.DictionaryV2,
    present,
  });
  const packed = packedText(dictionaryInput, 1, 256);
  assert.equal(packed, packedText(dictionaryInput, 1, 256));
  assert.equal(packed.nullCount, 1);
  assert.deepEqual([...packed.dictionary.valueOffsets], [0, 2, 3]);
  assert.deepEqual([...packed.dictionary.data], [...Buffer.from('éx')]);
  assert.deepEqual([...packed.indexes], indexes);
  assert.equal(packed.presence.definitions[0], 0);
  assert.equal(packed.presence.definitions[1], 1);
  assert.deepEqual([...packed.presence.checkpoints], [0, 255]);

  const dense = packedText(input({
    dictionaryData: Buffer.from('x'),
    dictionarySize: 1,
    indexes: [0],
    lengths: [1],
    mode: Encoding.Dictionary,
  }), 1, 1);
  assert.equal(dense.presence, undefined);
  assert.deepEqual([...dense.indexes], [0]);
});

test('skips unsupported input and dictionary layouts beyond packing budgets', () => {
  assert.equal(packedText(input(), 1, 0), undefined);
  assert.equal(packedText(input({ seeks: new Map() }), 1, 1), undefined);
  assert.equal(packedText(input({ encryption: {} }), 1, 1), undefined);
  assert.equal(packedText(input({ kind: OrcKind.Long }), 1, 1), undefined);
  assert.equal(packedText(input({ mode: 4 }), 1, 1), undefined);
  assert.equal(packedText(input({
    data: { byteLength: 0x80000000 },
    lengths: [0],
  }), 1, 1), undefined);
  assert.equal(packedText(input({
    mode: Encoding.Dictionary,
    dictionarySize: 1,
    present: [false],
  }), 1, 1), undefined);
  assert.equal(packedText(input({
    mode: Encoding.Dictionary,
    dictionarySize: 1,
  }), 1, orcDictionaryPackBudget / 4 + 1), undefined);
  assert.equal(packedText(input({
    mode: Encoding.Dictionary,
    dictionarySize: orcDictionaryPackBudget / 4 + 1,
  }), 1, 1), undefined);
  assert.equal(packedText(input({
    mode: Encoding.Dictionary,
    dictionarySize: 1,
    dictionaryData: Buffer.alloc(orcDictionaryPackBudget + 1),
    lengths: [orcDictionaryPackBudget + 1],
    indexes: [0],
  }), 1, 1), undefined);

  const tooLargeEntry = Buffer.alloc(1024 * 1024, 0x61);
  assert.equal(packedText(input({
    mode: Encoding.Dictionary,
    dictionarySize: 1,
    dictionaryData: tooLargeEntry,
    indexes: Array(9).fill(0),
    lengths: [tooLargeEntry.length],
  }), 1, 9), undefined);

  const uncached = input({
    columnCacheKey: 'packed-text-dictionary-over-cache-budget',
    mode: Encoding.Dictionary,
    dictionarySize: 1,
    dictionaryData: Buffer.alloc(3 * 1024 * 1024, 0x62),
    lengths: [3 * 1024 * 1024],
    indexes: [0],
  });
  const first = packedText(uncached, 1, 1);
  assert.equal(first.dictionary.data.byteLength, 3 * 1024 * 1024);
  assert.notEqual(packedText(uncached, 1, 1), first);
});

test('rejects corrupt dictionary indexes, lengths, and trailing data', () => {
  const base = {
    mode: Encoding.Dictionary,
    dictionarySize: 1,
    dictionaryData: Buffer.from('x'),
    lengths: [1],
  };
  for (const indexes of [[undefined], [-1], [1]]) {
    assert.throws(() => packedText(input({ ...base, indexes }), 1, 1), {
      icebergCode: 'CORRUPT_DATA',
    });
  }
  assert.throws(() => packedText(input({
    ...base,
    dictionaryData: Buffer.from([0xff]),
    indexes: [0],
  }), 1, 1));
  assert.throws(() => packedText(input({
    ...base,
    dictionaryData: Buffer.from('xy'),
    indexes: [0],
  }), 1, 1), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => packedText(input({
    ...base,
    dictionaryData: Buffer.from(''),
    lengths: [1],
    indexes: [0],
  }), 1, 1), { icebergCode: 'CORRUPT_DATA' });
});
