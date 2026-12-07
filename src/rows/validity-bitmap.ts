import { requiredIndexedValue } from '../required-value.js';

export function validBitmap(length: number): Uint8Array {
  const bitmap = new Uint8Array(Math.ceil(length / 8)).fill(0xff);
  if (length % 8) {
    bitmap[bitmap.length - 1] = (1 << (length & 7)) - 1;
  }
  return bitmap;
}

export function countByteBits(value: number): number {
  value -= (value >>> 1) & 0x55;
  value = (value & 0x33) + ((value >>> 2) & 0x33);
  return (value + (value >>> 4)) & 0x0f;
}

export function validRowsBefore(bitmap: Uint8Array, row: number): number {
  const end = row >>> 3;
  const tail = (bitmap[end] ?? 0) & ((1 << (row & 7)) - 1);
  let count = countByteBits(tail);
  for (let byte = 0; byte < end; byte++) {
    count += countByteBits(
      requiredIndexedValue(bitmap, byte, 'validity byte'),
    );
  }
  return count;
}

const nullsPerByte = Uint8Array.from(
  { length: 256 },
  (_, valid) => 8 - countByteBits(valid),
);
const nullsPerByteView = new DataView(
  nullsPerByte.buffer,
  nullsPerByte.byteOffset,
  nullsPerByte.byteLength,
);

export function copyNullBits(
  source: Uint8Array,
  start: number,
  end: number,
  target: Uint8Array,
  offset: number,
): number {
  let nulls = 0;
  if (((start | offset) & 7) === 0 && end - start >= 128) {
    const count = Math.floor((end - start) / 8);
    const from = start >>> 3;
    const to = offset >>> 3;
    for (let index = 0; index < count; index++) {
      const valid = source[from + index] ?? 0;
      target[to + index] = (target[to + index] ?? 0) & valid;
      nulls += nullsPerByteView.getUint8(valid);
    }
    start += count * 8;
    offset += count * 8;
  }
  for (let row = start; row < end;) {
    const skip = row & 7;
    const count = Math.min(8 - skip, end - row);
    const missing = (~(source[row >>> 3] ?? 0) >>> skip) & ((1 << count) - 1);
    if (missing) {
      nulls += countByteBits(missing);
      const byte = offset >>> 3;
      const shift = offset & 7;
      target[byte] = (target[byte] ?? 0) & ~(missing << shift);
      if (count + shift > 8) {
        target[byte + 1] =
          (target[byte + 1] ?? 0) & ~(missing >>> (8 - shift));
      }
    }
    row += count;
    offset += count;
  }
  return nulls;
}

export function setBit(bitmap: Uint8Array, index: number): void {
  const byte = index >>> 3;
  bitmap[byte] = (bitmap[byte] ?? 0) | (1 << (index & 7));
}

export function clearBit(bitmap: Uint8Array, index: number): void {
  const byte = index >>> 3;
  bitmap[byte] = (bitmap[byte] ?? 0) & ~(1 << (index & 7));
}
