import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  OrcColumnStreams,
} from '../../dist/orc/read/column-streams.js';
import {
  Calendar,
  Encoding,
  OrcKind,
  Stream,
  streamKey,
} from '../../dist/orc/schema.js';
import { Proto } from '../../dist/orc/wire.js';
import {
  OrcProtoWriter,
  orcWriteBits,
  orcWriteIntegers,
} from '../../dist/orc/write/wire.js';

function type(kind, options = {}) {
  return {
    kind,
    children: [],
    names: [],
    attrs: new Map(),
    ...options,
  };
}

function encoding(mode, dictionarySize) {
  const writer = new OrcProtoWriter().uint(1, mode);
  if (dictionarySize !== undefined) {
    writer.uint(2, dictionarySize);
  }
  return new Proto(writer.finish());
}

function streamMap(...entries) {
  return new Map(
    entries.map(([column, kind, data]) => [streamKey(column, kind), data]),
  );
}

function makeReader({
  kind = OrcKind.Int,
  types = [type(kind)],
  mode = Encoding.Direct,
  dictionarySize,
  streams = new Map(),
  streamDescriptors,
  seeks,
  encryption,
  zone,
  sequential = false,
  dictionaries,
  columnCacheKey,
  omitEncodings = false,
} = {}) {
  const descriptors = streamDescriptors ?? [...streams.entries()].map(
    ([key, data]) => {
      const column = Math.floor(key / 16);
      const stream = key - column * 16;
      return { key, column, kind: stream, offset: 0, length: data.length };
    },
  );
  const columns = {
    streams: descriptors,
    indexes: new Map(),
    blooms: new Map(),
    encodings: omitEncodings
      ? []
      : types.map((_, index) =>
          encoding(index === 0 ? mode : Encoding.Direct,
            index === 0 ? dictionarySize : undefined),
        ),
    zone,
    encryption,
  };
  const tail = {
    codec: 0,
    blockSize: 256 * 1024,
    readLimits: undefined,
    types,
    calendar: Calendar.ProlepticGregorian,
  };
  return new OrcColumnStreams(
    tail,
    columns,
    streams,
    seeks,
    dictionaries,
    columnCacheKey,
    sequential,
  );
}

function varint(value) {
  const bytes = [];
  while (value >= 128n) {
    bytes.push(Number(value & 127n) | 128);
    value >>= 7n;
  }
  bytes.push(Number(value));
  return Buffer.from(bytes);
}

function zigzag(value) {
  return value < 0n ? -2n * value - 1n : 2n * value;
}

function seek() {
  return {
    offset: 0,
    length: 0,
    decompressed: 0,
    discard: 0,
    bits: 0,
    partial: false,
  };
}

test('reads direct integer and bit streams and exact integer columns', () => {
  const integers = [1n, -2n, 4n];
  const reader = makeReader({
    streams: streamMap(
      [0, Stream.Data, orcWriteIntegers(integers, true)],
      [0, Stream.Present, orcWriteBits([true, false, true])],
    ),
    encryption: {
      masked: new Set([0]),
      columns: new Map(),
      ciphers: new Map(),
    },
  });

  assert.deepEqual(reader.stream(0, Stream.Length), Buffer.alloc(0));
  assert.deepEqual(reader.bits(0, Stream.Present, 3), [true, false, true]);
  assert.deepEqual(reader.integer(0, Stream.Data, 3, true), integers);
  assert.deepEqual(reader.primitive(0, OrcKind.Int, 3), [1, -2, 4]);
  assert.equal(reader.exactIntColumn(0, 3), undefined);
  const exact = makeReader({
    streams: streamMap(
      [0, Stream.Data, orcWriteIntegers(integers, true)],
    ),
  });
  assert.deepEqual(
    [...exact.exactIntColumn(0, 3)],
    [1, -2, 4],
  );
  assert.equal(reader.exactIntColumn(0, 0), undefined);
  assert.equal(reader.isMasked(0), true);
  assert.equal(reader.isMasked(1), false);
  assert.equal(reader.isMasked(undefined), false);
  reader.finish();

  const seekedBits = makeReader({
    streams: streamMap(
      [0, Stream.Present, orcWriteBits([true, false])],
    ),
    seeks: new Map([[streamKey(0, Stream.Present), seek()]]),
  });
  assert.deepEqual(seekedBits.bits(0, Stream.Present, 2), [true, false]);
});

test('reads sequential runs, bits, and byte payloads', () => {
  const integers = [7n, 8n, 9n];
  const reader = makeReader({
    streams: streamMap(
      [0, Stream.Data, orcWriteIntegers(integers, true)],
      [0, Stream.Present, orcWriteBits([false, true, false])],
    ),
    sequential: true,
  });

  assert.deepEqual(reader.primitive(0, OrcKind.Int, 3), [7, 8, 9]);
  assert.deepEqual(reader.bits(0, Stream.Present, 3), [false, true, false]);
  assert.deepEqual(
    reader.integer(0, Stream.Data, 3, true, true, true),
    [7, 8, 9],
  );
  reader.finish();

  const bytes = makeReader({
    streams: streamMap(
      [0, Stream.Data, Buffer.from('xy')],
      [0, Stream.Length, orcWriteIntegers([2n], false)],
    ),
    sequential: true,
  });
  assert.deepEqual(bytes.bytes(0, 1), [Buffer.from('xy')]);
  bytes.finish();

  const missing = makeReader({
    streams: streamMap(
      [0, Stream.Length, orcWriteIntegers([1n], false)],
    ),
    sequential: true,
  });
  assert.throws(() => missing.bytes(0, 1), /Truncated ORC stream/);
});

test('rejects absent encodings, invalid lengths, and invalid structures', () => {
  assert.throws(
    () => makeReader({ omitEncodings: true }).integer(0, Stream.Data, 1),
    /Missing ORC encoding/,
  );
  assert.throws(
    () => makeReader({ mode: 4 }).integer(0, Stream.Data, 1),
    /Unsupported ORC column encoding/,
  );

  const invalidLengths = makeReader({
    streams: streamMap(
      [0, Stream.Length, Buffer.from([0, 0xff, 0])],
    ),
  });
  assert.throws(() => invalidLengths.lengths(0, 3), /Invalid ORC value length/);

  const trailingBytes = makeReader({
    streams: streamMap(
      [0, Stream.Data, Buffer.from('ab')],
      [0, Stream.Length, orcWriteIntegers([1n], false)],
    ),
  });
  assert.throws(() => trailingBytes.bytes(0, 1), /Unexpected trailing ORC/);

  const seekedBytes = makeReader({
    streams: streamMap(
      [0, Stream.Data, Buffer.from('ab')],
      [0, Stream.Length, orcWriteIntegers([1n], false)],
    ),
    seeks: new Map([[streamKey(0, Stream.Data), seek()]]),
  });
  assert.deepEqual(seekedBytes.bytes(0, 1), [Buffer.from('a')]);

  assert.throws(
    () => makeReader().structColumns(0),
    /Expected an ORC struct/,
  );
  const struct = makeReader({
    types: [
      type(OrcKind.Struct, { children: [1], names: ['id'] }),
      type(OrcKind.Int, { fieldId: 7 }),
    ],
  });
  assert.deepEqual([...struct.structColumns(0)], [[7, 1]]);
});

test('returns no exact integer view when its type, stream, or seek excludes it', () => {
  const data = orcWriteIntegers([1n, 2n], true);
  assert.equal(
    makeReader({ kind: OrcKind.Float }).exactIntColumn(0, 2),
    undefined,
  );
  assert.equal(
    makeReader({ streams: streamMap([0, Stream.Data, data]), sequential: true })
      .exactIntColumn(0, 2),
    undefined,
  );
  assert.equal(
    makeReader({
      streams: streamMap([0, Stream.Data, data]),
      seeks: new Map(),
    }).exactIntColumn(0, 2),
    undefined,
  );
  assert.equal(
    makeReader({
      streams: streamMap(
        [0, Stream.Data, data],
        [0, Stream.Present, Buffer.alloc(0)],
      ),
    }).exactIntColumn(0, 2),
    undefined,
  );
  assert.equal(
    makeReader({ mode: 4 }).exactIntColumn(0, 2),
    undefined,
  );

  const v2 = makeReader({
    mode: Encoding.DirectV2,
    streams: streamMap([0, Stream.Data, Buffer.from([0, 10])]),
  });
  assert.deepEqual(v2.integer(0, Stream.Data, 3, true), [5n, 5n, 5n]);
});

test('decodes direct strings and cached v1 and v2 dictionaries', () => {
  const direct = makeReader({
    streams: streamMap(
      [0, Stream.Data, Buffer.from('hi')],
      [0, Stream.Length, orcWriteIntegers([2n], false)],
    ),
  });
  assert.deepEqual(direct.strings(0, 1), ['hi']);

  const v1 = makeReader({
    mode: Encoding.Dictionary,
    dictionarySize: 2,
    columnCacheKey: 'strings',
    streams: streamMap(
      [0, Stream.Data, orcWriteIntegers([0n, 1n, 0n], false)],
      [0, Stream.Length, orcWriteIntegers([1n, 1n], false)],
      [0, Stream.DictionaryData, Buffer.from('ab')],
    ),
  });
  assert.deepEqual(v1.strings(0, 3), ['a', 'b', 'a']);
  assert.deepEqual(v1.strings(0, 3), ['a', 'b', 'a']);

  const uncached = makeReader({
    mode: Encoding.Dictionary,
    dictionarySize: 2,
    streams: streamMap(
      [0, Stream.Data, orcWriteIntegers([1n], false)],
      [0, Stream.Length, orcWriteIntegers([1n, 1n], false)],
      [0, Stream.DictionaryData, Buffer.from('ab')],
    ),
  });
  assert.deepEqual(uncached.strings(0, 1), ['b']);

  const v2 = makeReader({
    mode: Encoding.DictionaryV2,
    dictionarySize: 2,
    streams: streamMap(
      [0, Stream.Data, Buffer.from([0x40, 0x02, 0x40])],
      [0, Stream.Length, Buffer.from([0x40, 0x01, 0xc0])],
      [0, Stream.DictionaryData, Buffer.from('xy')],
    ),
  });
  assert.deepEqual(v2.strings(0, 3), ['x', 'y', 'x']);

  const invalid = makeReader({
    mode: Encoding.Dictionary,
    dictionarySize: 2,
    streams: streamMap(
      [0, Stream.Data, orcWriteIntegers([2n], false)],
      [0, Stream.Length, orcWriteIntegers([1n, 1n], false)],
      [0, Stream.DictionaryData, Buffer.from('ab')],
    ),
  });
  assert.throws(() => invalid.strings(0, 1), /Invalid ORC dictionary index/);
});

test('decodes floats and decimals and validates their stream boundaries', () => {
  const float = Buffer.alloc(4);
  float.writeFloatLE(1.25);
  assert.deepEqual(
    makeReader({ streams: streamMap([0, Stream.Data, float]) }).primitive(
      0,
      OrcKind.Float,
      1,
    ),
    [1.25],
  );

  const double = Buffer.alloc(8);
  double.writeDoubleLE(-3.5);
  assert.deepEqual(
    makeReader({ streams: streamMap([0, Stream.Data, double]) }).primitive(
      0,
      OrcKind.Double,
      1,
    ),
    [-3.5],
  );

  assert.throws(
    () => makeReader({
      streams: streamMap([0, Stream.Data, Buffer.alloc(3)]),
    }).primitive(0, OrcKind.Float, 1),
    /Invalid ORC floating-point stream length/,
  );
  const seekedFloat = makeReader({
    streams: streamMap([0, Stream.Data, Buffer.concat([float, Buffer.of(9)])]),
    seeks: new Map([[streamKey(0, Stream.Data), seek()]]),
  });
  assert.deepEqual(seekedFloat.primitive(0, OrcKind.Float, 1), [1.25]);
  const sequentialFloat = makeReader({
    streams: streamMap([0, Stream.Data, float]),
    sequential: true,
  });
  assert.deepEqual(sequentialFloat.primitive(0, OrcKind.Float, 1), [1.25]);
  sequentialFloat.finish();

  const scales = [2n, -1n, 0n];
  const decimalData = Buffer.concat([
    varint(zigzag(123n)),
    varint(zigzag(45n)),
    varint(zigzag(-6n)),
  ]);
  const decimal = makeReader({
    streams: streamMap(
      [0, Stream.Data, decimalData],
      [0, Stream.Secondary, orcWriteIntegers(scales, true)],
    ),
  });
  assert.deepEqual(
    decimal.primitive(0, OrcKind.Decimal, 3),
    ['1.23', '450', '-6'],
  );

  const sequentialDecimal = makeReader({
    streams: streamMap(
      [0, Stream.Data, Buffer.concat([varint(2n), Buffer.of(0)])],
      [0, Stream.Secondary, orcWriteIntegers([0n], true)],
    ),
    sequential: true,
  });
  assert.deepEqual(
    sequentialDecimal.primitive(0, OrcKind.Decimal, 1),
    ['1'],
  );

  const invalidScale = makeReader({
    streams: streamMap(
      [0, Stream.Data, varint(0n)],
      [0, Stream.Secondary, orcWriteIntegers([39n], true)],
    ),
  });
  assert.throws(
    () => invalidScale.primitive(0, OrcKind.Decimal, 1),
    /Invalid ORC decimal scale/,
  );

  const trailingDecimal = makeReader({
    streams: streamMap(
      [0, Stream.Data, Buffer.concat([varint(4n), Buffer.of(0)])],
      [0, Stream.Secondary, orcWriteIntegers([0n], true)],
    ),
  });
  assert.throws(
    () => trailingDecimal.primitive(0, OrcKind.Decimal, 1),
    /Unexpected data after ORC decimals/,
  );
});

test('dispatches primitive kinds and decodes timestamp offsets and nanos', () => {
  const byte = makeReader({
    kind: OrcKind.Byte,
    streams: streamMap([0, Stream.Data, Buffer.from([0xff, 0xfe])]),
  });
  assert.deepEqual(byte.primitive(0, OrcKind.Byte, 1), [-2]);
  const seekedByte = makeReader({
    kind: OrcKind.Byte,
    streams: streamMap([0, Stream.Data, Buffer.from([0xff, 0xfe])]),
    seeks: new Map([[streamKey(0, Stream.Data), seek()]]),
  });
  assert.deepEqual(seekedByte.primitive(0, OrcKind.Byte, 1), [-2]);
  const sequentialByte = makeReader({
    kind: OrcKind.Byte,
    streams: streamMap([0, Stream.Data, Buffer.from([0xff, 0xfe])]),
    sequential: true,
  });
  assert.deepEqual(sequentialByte.primitive(0, OrcKind.Byte, 1), [-2]);
  sequentialByte.finish();

  const bool = makeReader({
    kind: OrcKind.Boolean,
    streams: streamMap(
      [0, Stream.Data, orcWriteBits([true, false])],
    ),
  });
  assert.deepEqual(bool.primitive(0, OrcKind.Boolean, 2), [true, false]);

  for (const kind of [OrcKind.Short, OrcKind.Int]) {
    const reader = makeReader({
      kind,
      streams: streamMap([0, Stream.Data, orcWriteIntegers([3n], true)]),
    });
    assert.deepEqual(reader.primitive(0, kind, 1), [3]);
  }
  const long = makeReader({
    kind: OrcKind.Long,
    streams: streamMap([0, Stream.Data, orcWriteIntegers([-3n], true)]),
  });
  assert.deepEqual(long.primitive(0, OrcKind.Long, 1), [-3n]);
  const date = makeReader({
    kind: OrcKind.Date,
    streams: streamMap([0, Stream.Data, orcWriteIntegers([0n], true)]),
  });
  assert.deepEqual(date.primitive(0, OrcKind.Date, 1), [0]);

  for (const kind of [OrcKind.String, OrcKind.Char, OrcKind.Varchar]) {
    const reader = makeReader({
      kind,
      streams: streamMap(
        [0, Stream.Data, Buffer.from('a')],
        [0, Stream.Length, orcWriteIntegers([1n], false)],
      ),
    });
    assert.deepEqual(reader.primitive(0, kind, 1), ['a']);
  }
  for (const kind of [OrcKind.Binary, OrcKind.Geometry, OrcKind.Geography]) {
    const reader = makeReader({
      kind,
      streams: streamMap(
        [0, Stream.Data, Buffer.from('a')],
        [0, Stream.Length, orcWriteIntegers([1n], false)],
      ),
    });
    assert.deepEqual(reader.primitive(0, kind, 1), [Buffer.from('a')]);
  }

  const timestampStreams = (seconds, nanos) => streamMap(
    [0, Stream.Data, orcWriteIntegers([seconds], true)],
    [0, Stream.Secondary, orcWriteIntegers([nanos], false)],
  );
  for (const zone of ['GMT-5', 'GMT+05:30', 'Africa/Monrovia']) {
    const seconds = zone === 'Africa/Monrovia'
      ? BigInt(Math.trunc((Date.UTC(1900, 0, 1) - 1_420_070_400_000) / 1000))
      : 0n;
    const reader = makeReader({
      kind: OrcKind.Timestamp,
      zone,
      streams: timestampStreams(seconds, 123_456_789n << 3n),
    });
    assert.equal(
      typeof reader.primitive(0, OrcKind.Timestamp, 1)[0],
      'bigint',
    );
  }
  const instant = makeReader({
    kind: OrcKind.TimestampInstant,
    streams: timestampStreams(0n, 0n),
  });
  assert.equal(
    typeof instant.primitive(0, OrcKind.TimestampInstant, 1)[0],
    'bigint',
  );

  const nativeDateTimeFormat = Intl.DateTimeFormat;
  try {
    Intl.DateTimeFormat = class {
      formatToParts() {
        return [{ type: 'timeZoneName', value: 'GMT' }];
      }
    };
    const utcOffset = makeReader({
      kind: OrcKind.Timestamp,
      zone: 'test/GMT',
      streams: timestampStreams(0n, 0n),
    });
    assert.equal(
      typeof utcOffset.primitive(0, OrcKind.Timestamp, 1)[0],
      'bigint',
    );
  } finally {
    Intl.DateTimeFormat = nativeDateTimeFormat;
  }

  const negative = makeReader({
    kind: OrcKind.Timestamp,
    streams: timestampStreams(-2_000_000_000n, 1_234_567n << 3n),
  });
  assert.equal(
    typeof negative.primitive(0, OrcKind.Timestamp, 1)[0],
    'bigint',
  );

  const invalidNanos = makeReader({
    kind: OrcKind.Timestamp,
    streams: timestampStreams(0n, 1_000_000_000n << 3n),
  });
  assert.throws(
    () => invalidNanos.primitive(0, OrcKind.Timestamp, 1),
    /Invalid ORC timestamp nanos/,
  );
  assert.throws(
    () => makeReader().primitive(0, OrcKind.Union, 1),
    /Unsupported ORC column kind/,
  );
});
