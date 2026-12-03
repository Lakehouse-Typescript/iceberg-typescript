import assert from 'node:assert/strict';
import test from 'node:test';
import { copyUtf8Spans } from '../../dist/rows/packed-utf8.js';

test('rejects oversized packed UTF-8 span totals before allocation', () => {
  const packed = {
    length: 1,
    nullCount: 0,
    valueOffsets: Int32Array.of(0, 0x60000000),
    data: new Uint8Array(),
  };
  const spans = [
    { packed, start: 0, end: 1 },
    { packed, start: 0, end: 1 },
  ];

  assert.throws(() => copyUtf8Spans(spans, 2), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
});
