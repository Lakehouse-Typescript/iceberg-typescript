import assert from 'node:assert/strict';
import { test } from 'node:test';
import { compactStruct } from '../../dist/parquet/thrift.js';
import { parquetGcmModuleOverhead } from '../../dist/parquet/format.js';
import {
  mightContainParquetValue,
  parquetBloomProbe,
  parquetBloomValue,
  plaintextParquetBloomModules,
  readParquetBloom,
} from '../../dist/parquet/read/encoding/bloom.js';

function bloomHeader(size, overrides = {}) {
  return Buffer.from(compactStruct({
    field_1: size,
    field_2: { field_1: {} },
    field_3: { field_1: {} },
    field_4: { field_1: {} },
    ...overrides,
  }));
}

function rangeFile(bytes, reads = []) {
  return {
    size: bytes.length,
    async read(offset, length) {
      reads.push([offset, length]);
      return Buffer.from(bytes.subarray(offset, offset + length));
    },
  };
}

function bloomFile(size = 512, withLength = true) {
  const header = bloomHeader(size);
  const bitset = Buffer.alloc(size);
  for (let index = 0; index < size; index++) {
    bitset[index] = index % 251;
  }
  const bytes = Buffer.concat([
    Buffer.from('PAR1'), header, bitset, Buffer.alloc(32),
  ]);
  const footerOffset = 4 + header.length + bitset.length;
  const column = {
    bloom_filter_offset: 4n,
    ...(withLength && { bloom_filter_length: header.length + size }),
  };
  return { bytes, column, footerOffset, header, bitset };
}

test('reads plain bloom headers and fetches old offset-only bitsets separately',
  async () => {
    const withLength = bloomFile();
    const modules = plaintextParquetBloomModules(
      withLength.bytes, withLength.column, withLength.footerOffset,
    );
    assert.deepEqual(modules.header, withLength.header);
    assert.deepEqual(modules.bitset, withLength.bitset);

    const reads = [];
    const words = await readParquetBloom(
      rangeFile(withLength.bytes, reads),
      withLength.column,
      withLength.footerOffset,
    );
    assert.ok(words instanceof Uint32Array);
    assert.equal(words.length, withLength.bitset.length / 4);
    assert.equal(words[0], withLength.bitset.readUInt32LE(0));
    assert.deepEqual(reads, [[4, withLength.header.length + 512]]);

    const offsetOnly = bloomFile(512, false);
    const oldReads = [];
    const oldWords = await readParquetBloom(
      rangeFile(offsetOnly.bytes, oldReads),
      offsetOnly.column,
      offsetOnly.footerOffset,
    );
    assert.equal(oldWords.length, 128);
    assert.deepEqual(oldReads, [
      [4, 256],
      [4 + offsetOnly.header.length, 512],
    ]);
  },
);

test('accepts encrypted bloom modules and ignores malformed optional indexes',
  async () => {
    const size = 64;
    const header = bloomHeader(size);
    const headerModuleLength = header.length + parquetGcmModuleOverhead;
    const headerEnvelope = Buffer.alloc(headerModuleLength);
    headerEnvelope.writeUInt32LE(headerModuleLength - 4, 0);
    const encryptedBits = Buffer.alloc(size + parquetGcmModuleOverhead, 0x5a);
    const bytes = Buffer.concat([
      Buffer.from('PAR1'), headerEnvelope, encryptedBits, Buffer.alloc(32),
    ]);
    const column = {
      bloom_filter_offset: 4n,
      bloom_filter_length: headerModuleLength + encryptedBits.length,
    };
    const footerOffset = 4 + column.bloom_filter_length;
    const opened = [];
    const open = (input, isHeader) => {
      opened.push(isHeader);
      return isHeader
        ? Buffer.concat([header, Buffer.alloc(parquetGcmModuleOverhead)])
        : Buffer.from(input.subarray(0, size));
    };
    const encrypted = await readParquetBloom(
      rangeFile(bytes), column, footerOffset, open,
    );
    assert.equal(encrypted.length, size / 4);
    assert.deepEqual(opened, [true, false]);

    const invalidLengths = [
      { ...column, bloom_filter_offset: 3n },
      { ...column, bloom_filter_offset: BigInt(footerOffset) },
      { ...column, bloom_filter_length: Number.NaN },
      { ...column, bloom_filter_length: 31 },
      { ...column, bloom_filter_length: Number.MAX_SAFE_INTEGER },
    ];
    for (const invalid of invalidLengths) {
      assert.equal(
        await readParquetBloom(rangeFile(bytes), invalid, footerOffset),
        undefined,
      );
    }

    const badHeader = bloomHeader(32, { field_2: { field_2: {} } });
    const badBytes = Buffer.concat([
      Buffer.from('PAR1'), badHeader, Buffer.alloc(32), Buffer.alloc(16),
    ]);
    const badColumn = {
      bloom_filter_offset: 4n,
      bloom_filter_length: badHeader.length + 32,
    };
    const badFooter = 4 + badColumn.bloom_filter_length;
    assert.equal(
      plaintextParquetBloomModules(badBytes, badColumn, badFooter),
      undefined,
    );
    assert.equal(
      await readParquetBloom(rangeFile(badBytes), badColumn, badFooter),
      undefined,
    );
    assert.equal(
      plaintextParquetBloomModules(
        bytes,
        { ...column, bloom_filter_length: 1 },
        footerOffset,
      ),
      undefined,
    );
  },
);

test('encodes bloom values and creates type-aware probes', () => {
  assert.deepEqual(
    parquetBloomValue({ name: 'flag', type: 'BOOLEAN' }, true),
    Buffer.of(1),
  );
  assert.equal(
    parquetBloomValue({ name: 'count', type: 'INT32' }, -7).readInt32LE(),
    -7,
  );
  assert.equal(
    parquetBloomValue({ name: 'count', type: 'INT64' }, 9n).readBigInt64LE(),
    9n,
  );
  assert.equal(
    parquetBloomValue({ name: 'ratio', type: 'FLOAT' }, 1.5).readFloatLE(),
    1.5,
  );
  assert.equal(
    parquetBloomValue({ name: 'ratio', type: 'DOUBLE' }, 2.5).readDoubleLE(),
    2.5,
  );
  assert.deepEqual(
    parquetBloomValue({ name: 'label', type: 'BYTE_ARRAY' }, 'iceberg'),
    Buffer.from('iceberg'),
  );
  assert.deepEqual(
    parquetBloomValue(
      { name: 'payload', type: 'FIXED_LEN_BYTE_ARRAY', type_length: 2 },
      Uint8Array.of(0x12, 0x34),
    ),
    Buffer.from([0x12, 0x34]),
  );
  assert.throws(
    () => parquetBloomValue({ name: 'flag', type: 'BOOLEAN' }, 1),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const int32 = { name: 'count', type: 'INT32' };
  const integerProbe = parquetBloomProbe(int32, 'int');
  assert.deepEqual(integerProbe('int', 7), [
    parquetBloomValue(int32, 7n),
  ]);
  assert.equal(
    parquetBloomProbe({
      ...int32,
      logical_type: { type: 'INTEGER', bitWidth: 32, isSigned: false },
    }, 'int'),
    undefined,
  );

  const floating = { name: 'value', type: 'DOUBLE' };
  const floatingProbe = parquetBloomProbe(floating, 'double');
  assert.equal(floatingProbe('double', Number.NaN), undefined);
  assert.equal(floatingProbe('double', 0).length, 2);
  assert.equal(
    mightContainParquetValue(
      new Uint32Array(64).fill(0xffff_ffff), floatingProbe, 'double', 0,
    ),
    true,
  );
  assert.equal(
    mightContainParquetValue(
      new Uint32Array([0]),
      () => { throw new Error('invalid literal'); },
      'double',
      0,
    ),
    true,
  );
});

test('probes dates, timestamps, decimals, UUIDs, and fixed binary values', () => {
  const day = { name: 'day', type: 'INT32', logical_type: { type: 'DATE' } };
  const dayProbe = parquetBloomProbe(day, 'date');
  assert.deepEqual(dayProbe('date', 20), [parquetBloomValue(day, 20n)]);
  assert.equal(dayProbe('string', '2026-12-02'), undefined);
  const legacyDay = parquetBloomProbe({
    ...day,
    logical_type: undefined,
    converted_type: 'DATE',
  }, 'date');
  assert.deepEqual(
    legacyDay('date', 20),
    [parquetBloomValue(day, 20n)],
  );

  const millis = {
    name: 'created',
    type: 'INT64',
    logical_type: {
      type: 'TIMESTAMP',
      isAdjustedToUTC: true,
      unit: 'MILLIS',
    },
  };
  const timestamp = parquetBloomProbe(millis, 'timestamp');
  assert.deepEqual(timestamp('timestamp', 1_234_000n), [
    parquetBloomValue(millis, 1234n),
  ]);
  assert.equal(timestamp('timestamp', 1_234_001n), undefined);
  assert.equal(timestamp('timestamp_ns', 1_234_000n), undefined);
  const timestampNs = parquetBloomProbe(millis, 'timestamp_ns');
  assert.deepEqual(timestampNs('timestamp_ns', 2_000_000n), [
    parquetBloomValue(millis, 2n),
  ]);
  const nanos = parquetBloomProbe({
    ...millis,
    logical_type: { ...millis.logical_type, unit: 'NANOS' },
  }, 'timestamp_ns');
  assert.deepEqual(nanos('timestamp_ns', 17n), [
    parquetBloomValue(millis, 17n),
  ]);
  const legacyMicros = parquetBloomProbe({
    name: 'created',
    type: 'INT64',
    converted_type: 'TIMESTAMP_MICROS',
  }, 'timestamp');
  assert.deepEqual(legacyMicros('timestamp', 42n), [
    parquetBloomValue(millis, 42n),
  ]);

  const decimal = {
    name: 'amount',
    type: 'INT32',
    logical_type: { type: 'DECIMAL', precision: 9, scale: 2 },
  };
  assert.deepEqual(
    parquetBloomProbe(decimal, 'decimal(9,2)')('decimal(9,2)', '5.00'),
    [parquetBloomValue(decimal, 500n)],
  );
  assert.equal(
    parquetBloomProbe({
      ...decimal,
      logical_type: { ...decimal.logical_type, scale: 3 },
    }, 'decimal(9,2)'),
    undefined,
  );
  const fixedDecimal = {
    name: 'fixedAmount',
    type: 'FIXED_LEN_BYTE_ARRAY',
    type_length: 3,
    logical_type: { type: 'DECIMAL', precision: 9, scale: 2 },
  };
  assert.deepEqual(
    parquetBloomProbe(fixedDecimal, 'decimal(9,2)')('decimal(9,2)', '5.00'),
    [Buffer.from([0, 1, 244])],
  );
  assert.equal(parquetBloomProbe({
    ...fixedDecimal,
    type_length: undefined,
  }, 'decimal(9,2)'), undefined);

  const uuid = parquetBloomProbe({
    name: 'id',
    type: 'FIXED_LEN_BYTE_ARRAY',
    type_length: 16,
    logical_type: { type: 'UUID' },
  }, 'uuid');
  assert.equal(uuid('uuid', '00000000-0000-0000-0000-000000000001')[0].length,
    16);
  const fixedBinary = parquetBloomProbe({
    name: 'token',
    type: 'FIXED_LEN_BYTE_ARRAY',
    type_length: 2,
  }, 'fixed[2]');
  assert.deepEqual(fixedBinary('fixed[2]', Uint8Array.of(7, 8)), [
    Buffer.from([7, 8]),
  ]);
  assert.throws(() => fixedBinary('fixed[2]', Uint8Array.of(7)), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.throws(
    () => parquetBloomValue({ name: 'id', type: 'INT32' }, Number.MAX_VALUE),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.equal(
    mightContainParquetValue(new Uint32Array(1), () => [], 'int', 1),
    false,
  );
});

test(
  'covers optional bloom ranges and physical paths',
  async () => {
    const offsetOnly = bloomFile(64, false);
    assert.deepEqual(
      plaintextParquetBloomModules(
        offsetOnly.bytes, offsetOnly.column, offsetOnly.footerOffset,
      ).bitset,
      offsetOnly.bitset,
    );
    assert.equal(
      plaintextParquetBloomModules(
        offsetOnly.bytes,
        { ...offsetOnly.column, bloom_filter_offset: 3n },
        offsetOnly.footerOffset,
      ),
      undefined,
    );
    assert.equal(
      plaintextParquetBloomModules(
        offsetOnly.bytes,
        {
          ...offsetOnly.column,
          bloom_filter_length: offsetOnly.header.length + 63,
        },
        offsetOnly.footerOffset,
      ),
      undefined,
    );

    const truncated = Buffer.concat([
      Buffer.from('PAR1'), Buffer.from([0x8f]), Buffer.alloc(4),
    ]);
    assert.equal(
      plaintextParquetBloomModules(
        truncated,
        { bloom_filter_offset: 4n },
        5,
      ),
      undefined,
    );

    const shortEncrypted = rangeFile(Buffer.from('PAR1\0'));
    assert.equal(
      await readParquetBloom(
        shortEncrypted, { bloom_filter_offset: 4n }, 5, () => Buffer.alloc(0),
      ),
      undefined,
    );
    const shortHeader = rangeFile(Buffer.concat([
      Buffer.from('PAR1'), Buffer.alloc(64),
    ]));
    assert.equal(
      await readParquetBloom(
        shortHeader,
        { bloom_filter_offset: 4n, bloom_filter_length: 32 },
        36,
        () => Buffer.alloc(0),
      ),
      undefined,
    );

    const mismatched = bloomFile(64, false);
    assert.equal(
      await readParquetBloom(
        rangeFile(Buffer.concat([mismatched.bytes, Buffer.alloc(64)])),
        {
          ...mismatched.column,
          bloom_filter_length: mismatched.header.length + 65,
        },
        4 + mismatched.header.length + 65,
      ),
      undefined,
    );

    const size = 64;
    const header = bloomHeader(size);
    const headerModuleLength = header.length + parquetGcmModuleOverhead;
    const headerEnvelope = Buffer.alloc(headerModuleLength);
    headerEnvelope.writeUInt32LE(headerModuleLength - 4, 0);
    const moduleLength = headerModuleLength + size + parquetGcmModuleOverhead;
    const encryptedFile = rangeFile(Buffer.concat([
      Buffer.from('PAR1'), headerEnvelope,
      Buffer.alloc(size + parquetGcmModuleOverhead),
    ]));
    assert.equal(
      await readParquetBloom(
        encryptedFile,
        { bloom_filter_offset: 4n, bloom_filter_length: moduleLength },
        4 + moduleLength,
        (input, isHeader) => isHeader
          ? Buffer.concat([header, Buffer.alloc(parquetGcmModuleOverhead)])
          : Buffer.alloc(size - 1),
      ),
      undefined,
    );

    assert.throws(
      () => parquetBloomValue({ name: 'ratio', type: 'FLOAT' }, true),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    assert.deepEqual(
      parquetBloomValue({ name: 'flag', type: 'BOOLEAN' }, false),
      Buffer.of(0),
    );
    assert.deepEqual(
      parquetBloomValue(
        { name: 'payload', type: 'BYTE_ARRAY' }, Uint8Array.of(1),
      ),
      Buffer.of(1),
    );

    const legacyMillis = parquetBloomProbe({
      name: 'created', type: 'INT64', converted_type: 'TIMESTAMP_MILLIS',
    }, 'timestamp');
    assert.deepEqual(legacyMillis('timestamp', 1_234_000n), [
      parquetBloomValue({ name: 'created', type: 'INT64' }, 1_234n),
    ]);
    assert.equal(
      parquetBloomProbe({ name: 'created', type: 'INT64' }, 'timestamp')(
        'timestamp', 1n,
      ),
      undefined,
    );
    assert.equal(parquetBloomProbe({
      name: 'created',
      type: 'INT64',
      logical_type: { type: 'TIMESTAMP', unit: 'NANOS' },
    }, 'timestamp')('timestamp', 1n), undefined);
    const legacyMicrosNs = parquetBloomProbe({
      name: 'created', type: 'INT64', converted_type: 'TIMESTAMP_MICROS',
    }, 'timestamp_ns');
    assert.deepEqual(legacyMicrosNs('timestamp_ns', 42_000n), [
      parquetBloomValue({ name: 'created', type: 'INT64' }, 42n),
    ]);

    assert.deepEqual(
      parquetBloomProbe({ name: 'count', type: 'INT64' }, 'long')('long', 4n),
      [parquetBloomValue({ name: 'count', type: 'INT64' }, 4n)],
    );
    assert.deepEqual(
      parquetBloomProbe({ name: 'time', type: 'INT64' }, 'time')('time', 4n),
      [parquetBloomValue({ name: 'time', type: 'INT64' }, 4n)],
    );
    assert.equal(parquetBloomProbe({ name: 'count', type: 'INT32' }, 'boolean'),
      undefined);
    assert.equal(parquetBloomProbe({ name: 'ratio', type: 'DOUBLE' }, 'float'),
      undefined);
    assert.deepEqual(
      parquetBloomProbe(
        { name: 'ratio', type: 'FLOAT' }, 'float',
      )('float', 1.5),
      [parquetBloomValue({ name: 'ratio', type: 'FLOAT' }, 1.5)],
    );
    assert.equal(parquetBloomProbe({ name: 'flag', type: 'BOOLEAN' }, 'string'),
      undefined);
    const stringProbe = parquetBloomProbe({
      name: 'label', type: 'BYTE_ARRAY',
    }, 'string');
    assert.deepEqual(
      stringProbe('string', 'iceberg'), [Buffer.from('iceberg')],
    );
    assert.equal(parquetBloomProbe({
      name: 'label', type: 'FIXED_LEN_BYTE_ARRAY', type_length: 4,
    }, 'string')('string', 'iceberg'), undefined);
  },
);
