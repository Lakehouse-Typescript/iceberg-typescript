import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  IcebergError, IcebergReadLimitError, isIcebergReadLimitError,
  validateReadLimits,
} from 'iceberg-typescript';
import { isIcebergReadLimitError as isLimit } from 'iceberg-typescript/errors';
import { TableScan } from 'iceberg-typescript/scan';
import { decodeAvro, decodeAvroFile } from 'iceberg-typescript/avro';
import { decodeOrc, decodeOrcFile } from 'iceberg-typescript/orc';
import {
  decodeParquet, decodeParquetFile, decodeParquetFileRows, encodeParquet,
} from 'iceberg-typescript/parquet';
import { openPuffin } from 'iceberg-typescript/puffin';

const schema = {
  type: 'struct', 'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

test('checks every supplied budget at scan creation', () => {
  for (const limits of [undefined, {}, { parquetFooterBytes: 2 ** 31 - 1 }]) {
    validateReadLimits(limits);
  }
  for (const readLimits of [
    null, [], 'file', { parquetPageVales: 1 }, { parquetFooterBytes: 2 ** 31 },
    ...[0, -1, 0.1, Infinity, NaN, 2 ** 53, '1', 1n, null].map(
      (avroBlockRecords) => ({ avroBlockRecords }),
    ),
  ]) {
    const invalid = { icebergCode: 'INVALID_ARGUMENT' };
    assert.throws(() => validateReadLimits(readLimits), invalid);
    assert.throws(() => new TableScan({}, { limit: 0, readLimits }), invalid);
  }
});

test('checks format limits before reading a range or parsing bytes', async () => {
  let reads = 0;
  const bytes = new Uint8Array();
  const file = {
    size: 1024,
    async read() {
      reads++;
      return bytes;
    },
  };
  const avro = { readLimits: { avroBlockRecords: 0 } };
  const orc = { readLimits: { orcCollectionItems: 0 } };
  const parquet = { readLimits: { parquetPageValues: 0 } };
  for (const read of [
    () => decodeAvro(bytes, avro),
    () => decodeAvroFile(file, schema, avro),
    () => decodeOrc(bytes, schema, orc),
    () => decodeOrcFile(file, schema, orc),
    () => decodeParquet(bytes, schema, parquet),
    () => decodeParquetFile(file, schema, parquet),
    () => decodeParquetFileRows(file, schema, { ...parquet, limit: 0 }),
    () => openPuffin(file, { readLimits: { puffinBlobBytes: 0 } }),
  ]) {
    await assert.rejects(async () => read(), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  assert.equal(reads, 0);
});

test('captures budgets for deferred reads and reports the measured size', async () => {
  const bytes = encodeParquet(schema, [{ id: 1 }]);
  const file = {
    size: bytes.length,
    async read(start, length) {
      return bytes.subarray(start, start + length);
    },
  };
  const options = {};
  const initial = decodeParquetFile(file, schema, options);
  options.readLimits = { parquetFooterBytes: 1 };
  assert.deepEqual(await Array.fromAsync(initial), [{ id: 1 }]);

  const readLimits = { parquetFooterBytes: 1 };
  let accesses = 0;
  const rows = decodeParquetFile(file, schema, {
    get readLimits() {
      accesses++;
      return readLimits;
    },
  });
  assert.equal(accesses, 1);
  readLimits.parquetFooterBytes = bytes.length;
  await assert.rejects(rows.next(), (error) => {
    assert.ok(error instanceof IcebergError);
    assert.ok(error instanceof IcebergReadLimitError);
    assert.ok(isLimit(error));
    assert.ok(isIcebergReadLimitError(error, 'Parquet footer', 'other'));
    assert.equal(isLimit(error, 'other'), false);
    assert.equal(error.icebergCode, 'DATA_SIZE_LIMIT');
    assert.equal(error.resource, 'Parquet footer');
    assert.equal(error.limitName, 'parquetFooterBytes');
    const view = new DataView(bytes.buffer, bytes.byteOffset);
    assert.equal(error.actual, view.getUint32(bytes.length - 8, true));
    assert.equal(error.limit, 1);
    assert.equal(error.unit, 'bytes');
    return true;
  });
  assert.equal(isLimit(new IcebergError('DATA_SIZE_LIMIT', 'write')), false);
  assert.equal(isLimit(null), false);
  const legacy = new IcebergReadLimitError('internal', 2, 1);
  assert.equal(legacy.limitName, undefined);
  assert.ok(isLimit(legacy, 'internal'));
  const result = await decodeParquetFileRows(file, schema, { readLimits });
  assert.deepEqual(result, [{ id: 1 }]);
});

test('captures inherited and non-enumerable limits once per scan', async () => {
  let accesses = 0;
  class Settings {
    get parquetPageValues() {
      accesses++;
      return 42;
    }
  }
  const readLimits = Object.defineProperty(new Settings(), 'avroBlockRecords', {
    value: 123,
  });
  const scan = new TableScan({
    async *rows(options) {
      yield options.readLimits;
    },
  }, { readLimits });
  const expected = [{ avroBlockRecords: 123, parquetPageValues: 42 }];
  assert.deepEqual(await Array.fromAsync(scan), expected);
  assert.deepEqual(await Array.fromAsync(scan), expected);
  assert.equal(accesses, 1);
});
