import assert from 'node:assert/strict';
import test from 'node:test';
import { ByteWriter } from '../../../dist/parquet/write/pages/byte-writer.js';
import { writeDeltaInt32 } from '../../../dist/parquet/delta.js';
import { ParquetReadCursor } from '../../../dist/parquet/read/file/cursor.js';
import {
  readParquetDeltaInt32,
} from '../../../dist/parquet/read/encoding/packed.js';

test('truncated Parquet value reads report corrupt data', () => {
  const truncated = new ParquetReadCursor(Uint8Array.of(128));
  assert.throws(() => readParquetDeltaInt32(truncated, 1), {
    icebergCode: 'CORRUPT_DATA',
  });
  assert.throws(() => new ParquetReadCursor(Uint8Array.of(0)).uint32(), {
    icebergCode: 'CORRUPT_DATA',
  });
});

test(
  'reports delta page bounds only for ordered INT32 values without wraparound',
  () => {
    for (const step of [5, -5, 0]) {
      const values = Int32Array.from(
        { length: 257 },
        (_, index) => 100 + index * step,
      );
      const output = new ByteWriter();
      assert.deepEqual(writeDeltaInt32(output, values, 2, 255, true), [
        Math.min(values[2], values[254]),
        Math.max(values[2], values[254]),
      ]);
      assert.deepEqual(
        readParquetDeltaInt32(new ParquetReadCursor(output.getBytes()), 253),
        values.slice(2, 255),
      );
    }
    const wrapped = Int32Array.from(
      { length: 257 },
      (_, index) => 0x7fffffff - 16 + index,
    );
    assert.equal(
      writeDeltaInt32(new ByteWriter(), wrapped, 0, wrapped.length, true),
      undefined,
    );
  },
);
