import assert from 'node:assert/strict';
import test from 'node:test';
import {
  CONTAINER_SIZE,
  MAX_ARRAY_CARDINALITY,
  NO_RUN_COOKIE,
  readBitmap,
} from '../../dist/deletes/roaring-bitmap.js';

const runCookie = 12347;

function arrayBitmap(containers, offsets) {
  const count = containers.length;
  const header = Buffer.alloc(8 + count * 8);
  header.writeUInt32LE(NO_RUN_COOKIE);
  header.writeUInt32LE(count, 4);
  let cursor = header.length;
  const payloads = [];
  for (const [index, item] of containers.entries()) {
    const { key = index, values = [], bitset = false } = item;
    const cardinality = item.cardinality ?? values.length;
    header.writeUInt16LE(key, 8 + index * 4);
    header.writeUInt16LE(cardinality - 1, 10 + index * 4);
    header.writeUInt32LE(offsets?.[index] ?? cursor,
      8 + count * 4 + index * 4);
    const payload = Buffer.alloc(bitset ? 8192 : values.length * 2);
    for (const [valueIndex, value] of values.entries()) {
      if (bitset) {
        const byte = value >>> 3;
        payload[byte] |= 1 << (value & 7);
      } else {
        payload.writeUInt16LE(value, valueIndex * 2);
      }
    }
    payloads.push(payload);
    cursor += payload.length;
  }
  return Buffer.concat([header, ...payloads], cursor);
}

function runBitmap(containers) {
  const count = containers.length;
  const flagsSize = Math.ceil(count / 8);
  const keys = 4 + flagsSize;
  const offsets = keys + count * 4;
  const headerSize = offsets + (count >= 4 ? count * 4 : 0);
  const header = Buffer.alloc(headerSize);
  header.writeUInt32LE(runCookie + ((count - 1) << 16));
  let cursor = headerSize;
  const payloads = [];
  for (const [index, container] of containers.entries()) {
    const { key = index, ranges } = container;
    header[4 + (index >> 3)] |= 1 << (index & 7);
    const cardinality = container.cardinality ?? ranges.reduce(
      (sum, range) => sum + range.length, 0,
    );
    header.writeUInt16LE(key, keys + index * 4);
    header.writeUInt16LE(cardinality - 1, keys + index * 4 + 2);
    if (count >= 4) {
      header.writeUInt32LE(cursor, offsets + index * 4);
    }
    const payload = Buffer.alloc(2 + ranges.length * 4);
    payload.writeUInt16LE(ranges.length);
    for (const [run, range] of ranges.entries()) {
      payload.writeUInt16LE(range.start, 2 + run * 4);
      payload.writeUInt16LE(range.length - 1, 4 + run * 4);
    }
    payloads.push(payload);
    cursor += payload.length;
  }
  return Buffer.concat([header, ...payloads], cursor);
}

function assertCorrupt(bytes, message) {
  assert.throws(() => readBitmap(bytes, 0), {
    icebergCode: 'CORRUPT_DATA',
    ...(message && { message }),
  });
}

test('reads array and bitset containers and applies row masks', () => {
  const array = readBitmap(arrayBitmap([{ key: 2, values: [3, 5, 9] }]), 0);
  const values = array.containers.get(2);
  assert.ok(values);
  assert.equal(values.cardinality, 3);
  assert.equal(values.contains(5), true);
  assert.equal(values.contains(4), false);
  assert.deepEqual([...values.positions(3, 9)], [3, 5]);
  const arrayMask = new Uint8Array(12);
  arrayMask[6] = 1;
  assert.equal(values.markRows(3, 9, 1, arrayMask), 1);
  assert.deepEqual([...arrayMask], [0, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 0]);
  assert.equal(array.end, 22);

  const bitsetValues = Array.from(
    { length: MAX_ARRAY_CARDINALITY + 1 },
    (_, value) => value,
  );
  const bitset = readBitmap(arrayBitmap([{
    key: 0,
    bitset: true,
    cardinality: bitsetValues.length,
    values: bitsetValues,
  }]), 0).containers.get(0);
  assert.ok(bitset);
  assert.equal(bitset.contains(MAX_ARRAY_CARDINALITY), true);
  assert.equal(bitset.contains(MAX_ARRAY_CARDINALITY + 1), false);
  assert.deepEqual([...bitset.positions(3, 12)], [3, 4, 5, 6, 7, 8, 9, 10, 11]);
  const bitsetMask = new Uint8Array(16);
  bitsetMask[5] = 1;
  assert.equal(bitset.markRows(3, 12, 0, bitsetMask), 8);
});

test('reads run containers with and without indexed offsets', () => {
  const runs = runBitmap([
    {
      key: 0,
      ranges: [
        { start: 1, length: 3 },
        { start: 8, length: 2 },
        { start: 12, length: 3 },
      ],
    },
    { key: 1, ranges: [{ start: 4, length: 2 }] },
    { key: 2, ranges: [{ start: 7, length: 1 }] },
  ]);
  const decoded = readBitmap(runs, 0);
  const container = decoded.containers.get(0);
  assert.ok(container);
  assert.equal(container.cardinality, 8);
  assert.equal(container.contains(2), true);
  assert.equal(container.contains(6), false);
  assert.deepEqual([...container.positions(2, 10)], [2, 3, 8, 9]);
  const mask = new Uint8Array(12);
  mask[3] = 1;
  assert.equal(container.markRows(2, 10, 0, mask), 3);
  assert.deepEqual([...mask], [0, 0, 1, 1, 0, 0, 0, 0, 1, 1, 0, 0]);
  assert.equal(decoded.end, runs.length);

  const indexed = readBitmap(runBitmap(Array.from({ length: 4 }, (_, key) => ({
    key,
    ranges: [{ start: key, length: 1 }],
  }))), 0);
  assert.equal(indexed.containers.size, 4);
});

test('rejects malformed bitmap headers and containers', () => {
  const badCookie = Buffer.alloc(8);
  badCookie.writeUInt32LE(1);
  assertCorrupt(badCookie, 'Invalid Roaring bitmap cookie');

  const tooMany = Buffer.alloc(8);
  tooMany.writeUInt32LE(NO_RUN_COOKIE);
  tooMany.writeUInt32LE(CONTAINER_SIZE + 1, 4);
  assertCorrupt(tooMany, 'Too many Roaring bitmap containers');

  const shortHeader = Buffer.alloc(12);
  shortHeader.writeUInt32LE(NO_RUN_COOKIE);
  shortHeader.writeUInt32LE(1, 4);
  assertCorrupt(shortHeader, 'Truncated Roaring bitmap header');

  const badOrder = arrayBitmap([
    { key: 1, values: [1] },
    { key: 0, values: [2] },
  ]);
  assertCorrupt(badOrder, 'Invalid Roaring bitmap key order');
  assertCorrupt(arrayBitmap([{ values: [1] }], [15]),
    'Invalid Roaring bitmap container offset');
  assertCorrupt(arrayBitmap([{ values: [1, 2], cardinality: 2 }])
    .subarray(0, 18), 'Truncated Roaring array');
  assertCorrupt(arrayBitmap([{ values: [3, 3], cardinality: 2 }]),
    'Invalid Roaring array order');
  assertCorrupt(arrayBitmap([{
    values: [1], bitset: true, cardinality: MAX_ARRAY_CARDINALITY + 1,
  }]).subarray(0, 32), 'Truncated Roaring bitset');
  assertCorrupt(arrayBitmap([{
    values: [1], bitset: true, cardinality: MAX_ARRAY_CARDINALITY + 1,
  }]), 'Invalid Roaring bitset cardinality');

  const truncatedRun = Buffer.alloc(9);
  truncatedRun.writeUInt32LE(runCookie);
  truncatedRun[4] = 1;
  assertCorrupt(truncatedRun, 'Truncated Roaring runs');
  const shortRunPayload = Buffer.alloc(11);
  shortRunPayload.writeUInt32LE(runCookie);
  shortRunPayload[4] = 1;
  shortRunPayload.writeUInt16LE(1, 9);
  assertCorrupt(shortRunPayload, 'Truncated Roaring runs');
  assertCorrupt(runBitmap([{
    ranges: [{ start: 65_535, length: 2 }],
  }]), 'Invalid Roaring run container');
  assertCorrupt(runBitmap([{
    ranges: [{ start: 10, length: 3 }, { start: 12, length: 1 }],
  }]), 'Invalid Roaring run container');
  assertCorrupt(runBitmap([{
    cardinality: 1,
    ranges: [{ start: 1, length: 2 }],
  }]), 'Invalid Roaring run container');
});
