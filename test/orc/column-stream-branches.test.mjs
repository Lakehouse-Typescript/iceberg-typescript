import assert from 'node:assert/strict';
import test from 'node:test';
import { OrcColumnStreams } from '../../dist/orc/read/column-streams.js';
import {
  Calendar,
  Encoding,
  OrcKind,
  Stream,
  streamKey,
} from '../../dist/orc/schema.js';
import { Proto } from '../../dist/orc/wire.js';
import { OrcProtoWriter } from '../../dist/orc/write/wire.js';

function varint(value) {
  let next = BigInt(value);
  const bytes = [];
  while (next >= 128n) {
    bytes.push(Number(next & 127n) | 128);
    next >>= 7n;
  }
  bytes.push(Number(next));
  return bytes;
}

function rle(values, signed = false) {
  const output = [256 - values.length];
  for (const value of values) {
    const number = BigInt(value);
    let encoded = number;
    if (signed) {
      encoded = number < 0n ? -2n * number - 1n : 2n * number;
    }
    output.push(...varint(encoded));
  }
  return Buffer.from(output);
}

function reader({
  kind = OrcKind.Int,
  encoding = Encoding.Direct,
  dictionarySize,
  streams = new Map(),
  seeks,
  dictionaries,
  columnCacheKey,
  sequential = false,
  zone,
  encryption,
  calendar = Calendar.ProlepticGregorian,
} = {}) {
  const type = {
    kind,
    children: [],
    names: [],
    attrs: new Map(),
    fieldId: 1,
    ...(kind === OrcKind.Struct && { children: [1], names: ['value'] }),
  };
  const root = {
    kind: OrcKind.Struct,
    children: [1],
    names: ['value'],
    attrs: new Map(),
  };
  const encodingWriter = new OrcProtoWriter().uint(1, encoding);
  if (dictionarySize !== undefined) {
    encodingWriter.uint(2, dictionarySize);
  }
  const streamsByKind = [...streams.keys()].map((stream) => ({
    key: streamKey(1, stream),
    column: 1,
    kind: stream,
  }));
  const columns = {
    streams: streamsByKind,
    encodings: [new Proto(Buffer.alloc(0)), new Proto(encodingWriter.finish())],
    ...(zone !== undefined && { zone }),
    ...(encryption !== undefined && { encryption }),
  };
  const data = new Map([...streams].map(([stream, bytes]) => [
    streamKey(1, stream), bytes,
  ]));
  const tail = {
    types: [root, type],
    codec: 0,
    blockSize: 1024,
    calendar,
  };
  return new OrcColumnStreams(
    tail,
    columns,
    data,
    seeks,
    dictionaries,
    columnCacheKey,
    sequential,
  );
}

test('reads empty and encoded streams, seeks, and row-presence bits', () => {
  const empty = reader();
  assert.equal(empty.stream(1, Stream.Data).length, 0);
  assert.throws(() => empty.bits(1, Stream.Present, 2), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.equal(empty.isMasked(undefined), false);

  const key = streamKey(1, Stream.Data);
  const input = reader({
    kind: OrcKind.Int,
    streams: new Map([
      [Stream.Data, rle([-2, 4], true)],
      [Stream.Present, Buffer.from([255, 128])],
    ]),
    seeks: new Map([[key, { discard: 0, decompressed: 0 }]]),
  });
  assert.deepEqual(input.integer(1, Stream.Data, 2, true), [-2n, 4n]);
  assert.deepEqual(input.integer(1, Stream.Data, 2, true, true), [-2, 4]);
  assert.deepEqual(input.bits(1, Stream.Present, 1), [true]);
  const indexedBits = reader({
    streams: new Map([[Stream.Present, Buffer.from([255, 64])]]),
    seeks: new Map([[streamKey(1, Stream.Present), { discard: 0, bits: 1 }]]),
  });
  assert.deepEqual(indexedBits.bits(1, Stream.Present, 1), [true]);
  assert.deepEqual(input.lengths(1, 0), []);
  assert.throws(() => reader({ sequential: true }).integer(
    1, Stream.Data, 1,
  ), { icebergCode: 'CORRUPT_DATA' });
  const masked = reader({
    encryption: {
      masked: new Set([1]),
      columns: new Map(),
      ciphers: new Map(),
    },
  });
  assert.equal(masked.isMasked(1), true);
  assert.equal(masked.isMasked(2), false);
});

test('reads byte values, strings, and dictionaries with cached values', () => {
  const bytes = reader({
    kind: OrcKind.Byte,
    streams: new Map([
      [Stream.Data, Buffer.from([255, 255])],
    ]),
    seeks: new Map([[streamKey(1, Stream.Data), { discard: 0 }]]),
  });
  assert.deepEqual(bytes.primitive(1, OrcKind.Byte, 1), [-1]);
  const sequentialByte = reader({
    kind: OrcKind.Byte,
    sequential: true,
    streams: new Map([[Stream.Data, Buffer.from([255, 255])]]),
  });
  assert.deepEqual(sequentialByte.primitive(1, OrcKind.Byte, 1), [-1]);
  sequentialByte.finish();
  assert.deepEqual(reader({
    kind: OrcKind.Short,
    streams: new Map([[Stream.Data, rle([2], true)]]),
  }).primitive(1, OrcKind.Short, 1), [2]);

  const strings = reader({
    kind: OrcKind.String,
    streams: new Map([
      [Stream.Length, rle([3])],
      [Stream.Data, Buffer.from('orc')],
    ]),
  });
  assert.deepEqual(strings.strings(1, 1), ['orc']);
  assert.deepEqual(strings.primitive(1, OrcKind.String, 1), ['orc']);

  const dictionaryStreams = new Map([
    [Stream.Length, rle([1])],
    [Stream.DictionaryData, Buffer.from('x')],
    [Stream.Data, rle([0, 0])],
  ]);
  const dictionary = reader({
    kind: OrcKind.String,
    encoding: Encoding.Dictionary,
    dictionarySize: 1,
    streams: dictionaryStreams,
    seeks: new Map([[streamKey(1, Stream.Data), { discard: 0 }]]),
    columnCacheKey: 'cached-column',
  });
  assert.deepEqual(dictionary.strings(1, 2), ['x', 'x']);
  assert.deepEqual(dictionary.strings(1, 1), ['x']);
  assert.equal(dictionary.dictionaries.size, 1);

  for (const kind of [OrcKind.Char, OrcKind.Varchar]) {
    const text = reader({
      kind,
      streams: new Map([
        [Stream.Length, rle([1])],
        [Stream.Data, Buffer.from('x')],
      ]),
    });
    assert.deepEqual(text.primitive(1, kind, 1), ['x']);
  }

  const invalidIndex = reader({
    kind: OrcKind.String,
    encoding: Encoding.Dictionary,
    dictionarySize: 1,
    streams: new Map([
      [Stream.Length, rle([1])],
      [Stream.DictionaryData, Buffer.from('x')],
      [Stream.Data, rle([1])],
    ]),
  });
  assert.throws(() => invalidIndex.strings(1, 1), {
    icebergCode: 'CORRUPT_DATA',
    message: 'Invalid ORC dictionary index',
  });
});

test('validates encoding, lengths, structs, and exact integer fast paths', () => {
  const integers = reader({
    kind: OrcKind.Int,
    streams: new Map([[Stream.Data, rle([-1, 2], true)]]),
  });
  assert.deepEqual([...integers.exactIntColumn(1, 2)], [-1, 2]);
  assert.equal(integers.exactIntColumn(1, 0), undefined);
  assert.equal(reader({ kind: OrcKind.Long }).exactIntColumn(1, 1), undefined);
  assert.equal(reader({
    kind: OrcKind.Int,
    sequential: true,
  }).exactIntColumn(1, 1), undefined);
  assert.equal(reader({
    kind: OrcKind.Int,
    seeks: new Map(),
  }).exactIntColumn(1, 1), undefined);
  assert.equal(reader({
    kind: OrcKind.Int,
    streams: new Map([[Stream.Present, Buffer.from([255, 255])]]),
  }).exactIntColumn(1, 1), undefined);
  assert.equal(reader({ encoding: 4 }).exactIntColumn(1, 1), undefined);
  assert.throws(() => reader({ encoding: 4 }).integer(1, Stream.Data, 1), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.throws(() => reader().encoding(8), {
    icebergCode: 'CORRUPT_DATA',
  });
  const struct = reader({ kind: OrcKind.Struct });
  assert.deepEqual([...struct.structColumns(0)], [[1, 1]]);
  assert.throws(() => reader().structColumns(1), {
    icebergCode: 'CORRUPT_DATA',
  });

  const trailing = reader({
    streams: new Map([
      [Stream.Length, rle([1])],
      [Stream.Data, Buffer.from([1, 2])],
    ]),
  });
  assert.throws(() => trailing.bytes(1, 1), /Unexpected trailing ORC/);
  const indexed = reader({
    streams: new Map([
      [Stream.Length, rle([1])],
      [Stream.Data, Buffer.from([1, 2])],
    ]),
    seeks: new Map([[streamKey(1, Stream.Data), {}]]),
  });
  assert.deepEqual([...indexed.bytes(1, 1)[0]], [1]);

  const unsafeLength = reader({
    encoding: Encoding.DirectV2,
    streams: new Map([[Stream.Length, Buffer.from([
      0x38, 0x80, 0, 0, 0, 0, 0, 0, 0,
    ])]]),
    seeks: new Map([[streamKey(1, Stream.Length), { discard: 0 }]]),
  });
  assert.throws(() => unsafeLength.lengths(1, 1), {
    icebergCode: 'CORRUPT_DATA',
    message: 'Invalid ORC value length',
  });
});

test('decodes floating values, decimals, dates, and timestamp zones', () => {
  const floatBytes = Buffer.alloc(4);
  floatBytes.writeFloatLE(1.5);
  assert.deepEqual(reader({
    kind: OrcKind.Float,
    streams: new Map([[Stream.Data, floatBytes]]),
  }).primitive(1, OrcKind.Float, 1), [1.5]);

  const doubleBytes = Buffer.alloc(8);
  doubleBytes.writeDoubleLE(2.5);
  assert.deepEqual(reader({
    kind: OrcKind.Double,
    streams: new Map([[Stream.Data, doubleBytes]]),
  }).primitive(1, OrcKind.Double, 1), [2.5]);
  const indexedFloat = reader({
    kind: OrcKind.Double,
    streams: new Map([[Stream.Data, Buffer.from([...doubleBytes, 1])]]),
    seeks: new Map([[streamKey(1, Stream.Data), { decompressed: 0 }]]),
  });
  assert.deepEqual(indexedFloat.primitive(1, OrcKind.Double, 1), [2.5]);
  const sequentialFloat = reader({
    kind: OrcKind.Double,
    sequential: true,
    streams: new Map([[Stream.Data, doubleBytes]]),
  });
  assert.deepEqual(sequentialFloat.primitive(1, OrcKind.Double, 1), [2.5]);
  sequentialFloat.finish();
  assert.throws(() => reader({ kind: OrcKind.Float }).primitive(
    1, OrcKind.Float, 1,
  ), /Invalid ORC floating-point stream length/);

  const decimalBytes = Buffer.from([0xF6, 0x01, 0x02]);
  assert.deepEqual(reader({
    kind: OrcKind.Decimal,
    streams: new Map([
      [Stream.Secondary, rle([2, -1], true)],
      [Stream.Data, decimalBytes],
    ]),
  }).primitive(1, OrcKind.Decimal, 2), ['1.23', '10']);
  assert.throws(() => reader({
    kind: OrcKind.Decimal,
    streams: new Map([
      [Stream.Secondary, rle([39], true)],
      [Stream.Data, Buffer.from([0])],
    ]),
  }).primitive(1, OrcKind.Decimal, 1), /Invalid ORC decimal scale/);
  assert.throws(() => reader({
    kind: OrcKind.Decimal,
    streams: new Map([
      [Stream.Secondary, rle([0], true)],
      [Stream.Data, Buffer.from([2, 0])],
    ]),
  }).primitive(1, OrcKind.Decimal, 1), /Unexpected data after ORC decimals/);
  const indexedDecimal = reader({
    kind: OrcKind.Decimal,
    streams: new Map([
      [Stream.Secondary, rle([0], true)],
      [Stream.Data, Buffer.from([0, 1])],
    ]),
    seeks: new Map([[streamKey(1, Stream.Data), {}]]),
  });
  assert.deepEqual(indexedDecimal.primitive(1, OrcKind.Decimal, 1), ['0']);
  const sequentialDecimal = reader({
    kind: OrcKind.Decimal,
    sequential: true,
    streams: new Map([
      [Stream.Secondary, rle([2], true)],
      [Stream.Data, Buffer.from([0xF6, 0x01])],
    ]),
  });
  assert.deepEqual(
    sequentialDecimal.primitive(1, OrcKind.Decimal, 1), ['1.23'],
  );
  sequentialDecimal.finish();

  assert.deepEqual(reader({
    kind: OrcKind.Date,
    streams: new Map([[Stream.Data, rle([0], true)]]),
  }).primitive(1, OrcKind.Date, 1), [0]);
  const instant = (zone, kind = OrcKind.Timestamp) => reader({
    kind,
    zone,
    streams: new Map([
      [Stream.Data, rle([0], true)],
      [Stream.Secondary, rle([8])],
    ]),
  }).primitive(1, kind, 1)[0];
  assert.equal(typeof instant('GMT+05:30'), 'bigint');
  assert.equal(typeof instant('GMT-2'), 'bigint');
  assert.equal(typeof instant('America/New_York'), 'bigint');
  assert.equal(typeof instant('Africa/Abidjan'), 'bigint');
  assert.equal(typeof instant(undefined, OrcKind.TimestampInstant), 'bigint');
  assert.throws(() => reader({
    kind: OrcKind.Timestamp,
    streams: new Map([
      [Stream.Data, rle([0], true)],
      [Stream.Secondary, rle([8_000_000_000])],
    ]),
  }).primitive(1, OrcKind.Timestamp, 1), /Invalid ORC timestamp nanos/);
});

test('uses sequential streams and rejects trailing or unsupported values', () => {
  const sequential = reader({
    sequential: true,
    streams: new Map([
      [Stream.Data, rle([1, 2], true)],
      [Stream.Present, Buffer.from([255, 128])],
    ]),
  });
  assert.deepEqual(sequential.integer(1, Stream.Data, 2, true), [1n, 2n]);
  assert.deepEqual(sequential.bits(1, Stream.Present, 1), [true]);
  sequential.finish();

  const sequentialBytes = reader({
    sequential: true,
    streams: new Map([
      [Stream.Length, rle([1])],
      [Stream.Data, Buffer.from('x')],
    ]),
  });
  assert.deepEqual([...sequentialBytes.bytes(1, 1)[0]], [120]);
  sequentialBytes.finish();

  assert.throws(() => reader({ kind: OrcKind.List }).primitive(
    1, OrcKind.List, 1,
  ), { icebergCode: 'UNSUPPORTED_FEATURE' });
  assert.throws(
    () => reader({
      kind: OrcKind.Double,
      streams: new Map([[Stream.Data, Buffer.alloc(9)]]),
    }).primitive(1, OrcKind.Double, 1),
    /Invalid ORC floating-point stream length/,
  );
});

test('rejects a malformed time-zone offset from the runtime formatter', (t) => {
  t.mock.method(Intl, 'DateTimeFormat', function dateTimeFormat() {
    return { formatToParts: () => [] };
  });
  const timestamp = reader({
    kind: OrcKind.Timestamp,
    zone: 'America/New_York',
    streams: new Map([
      [Stream.Data, rle([0], true)],
      [Stream.Secondary, rle([8])],
    ]),
  });
  assert.throws(
    () => timestamp.primitive(1, OrcKind.Timestamp, 1),
    {
      icebergCode: 'CORRUPT_DATA',
      message: 'Invalid ORC writer time zone offset undefined',
    },
  );
});

test('accepts a bare GMT offset from the runtime formatter', (t) => {
  t.mock.method(Intl, 'DateTimeFormat', function dateTimeFormat() {
    return {
      formatToParts: () => [{ type: 'timeZoneName', value: 'GMT' }],
    };
  });
  const timestamp = reader({
    kind: OrcKind.Timestamp,
    zone: 'Europe/London',
    streams: new Map([
      [Stream.Data, rle([0], true)],
      [Stream.Secondary, rle([8])],
    ]),
  });
  assert.equal(
    typeof timestamp.primitive(1, OrcKind.Timestamp, 1)[0],
    'bigint',
  );
});
