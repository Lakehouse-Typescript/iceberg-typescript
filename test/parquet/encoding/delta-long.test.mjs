import assert from 'node:assert/strict';
import { test } from 'node:test';
import { writeDeltaInt64 } from '../../../dist/parquet/delta.js';
import { readParquetDeltaInt64 }
  from '../../../dist/parquet/read/encoding/packed.js';
import { ParquetReadCursor } from '../../../dist/parquet/read/file/cursor.js';
import { ByteWriter } from '../../../dist/parquet/write/pages/byte-writer.js';

test('packs narrow and wide INT64 deltas in consecutive blocks', () => {
  const values = [(1n << 63n) - 2n];
  function block(minimum, span, count = 128) {
    for (let i = 0; i < count; i++) {
      const delta = minimum + (i % 2 ? span : 0n);
      values.push(BigInt.asIntN(64, values.at(-1) + delta));
    }
  }
  block(99n, 2n);
  block((1n << 48n) - 2n, 0xffff_ffffn);
  block(-(1n << 50n), 0x1_0000_0000n);
  block(-0x8000_0001n, 7n);
  block(-(1n << 63n), (1n << 64n) - 1n, 38);
  const writer = new ByteWriter();
  writeDeltaInt64(writer, values);
  const bytes = writer.getBytes();
  const cursor = new ParquetReadCursor(bytes);
  assert.deepEqual(readParquetDeltaInt64(cursor, values.length),
    BigInt64Array.from(values));
  assert.equal(cursor.remaining, 0);
  // The last miniblock holds six full-width values and 26 padded slots.
  assert.deepEqual(bytes.slice(-26 * 8), new Uint8Array(26 * 8));
});
