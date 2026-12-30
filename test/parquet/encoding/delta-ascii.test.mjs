import assert from 'node:assert/strict';
import test from 'node:test';
import {
  writeDeltaAscii, writeDeltaBytes,
} from '../../../dist/parquet/delta.js';
import { ByteWriter } from '../../../dist/parquet/write/pages/byte-writer.js';

test('packed ASCII pages match byte-array encoding across suffix lengths', () => {
  const pattern = [
    '', 'x', null, 'x', 'xy', 'xyz', 'xy', undefined, 'xy\0',
    'a'.repeat(31), 'b'.repeat(32), 'c'.repeat(33), 'c'.repeat(66),
    'same', 'same', 'same/path/1', 'same/path/2', 'same/path/2000',
  ];
  const rows = Array.from(
    { length: 2000 }, (_, i) => pattern[i % pattern.length],
  );
  const bytes = rows.filter((value) => value != null)
    .map((value) => Buffer.from(value));
  const expected = new ByteWriter();
  writeDeltaBytes(expected, bytes, true);
  const actual = new ByteWriter();
  const input = ['outside', ...rows, 'outside'];
  writeDeltaAscii(actual, input, 1, input.length - 1, bytes.length);
  assert.deepEqual(actual.getBytes(), expected.getBytes());
});
