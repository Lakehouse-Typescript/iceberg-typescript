import { readIPCStream, Table } from 'arrow-typescript';
import assert from 'node:assert/strict';

export async function readTable(chunks) {
  const batches = await Array.fromAsync(readIPCStream(chunks));
  assert.ok(batches.length, 'Iceberg emits a batch even for empty scans');
  return new Table(batches[0].schema, batches);
}

export function ints(bytes) {
  return new Int32Array(bytes.buffer, bytes.byteOffset, bytes.byteLength / 4);
}

export function utf8Buffers(vector) {
  const [nullBitmap, offsets, values] = vector.buffers;
  return { nullBitmap, valueOffsets: ints(offsets), values };
}
