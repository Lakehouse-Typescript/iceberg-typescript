import assert from 'node:assert/strict';
import { isAscii } from 'node:buffer';
import { valueHash } from './model.mjs';

function valid(data, row) {
  const bit = data.offset + row;
  return (data.nullBitmap[bit >>> 3] & (1 << (bit & 7))) !== 0;
}

function intValues(data) {
  if (
    data.values instanceof Int32Array &&
    data.type.isSigned &&
    data.type.bitWidth === 32
  ) {
    return data.values;
  }
}

function hashes(data) {
  const ints = intValues(data);
  let read;
  if (ints) {
    read = (row) => Math.imul(ints[row], 0xa193d31f);
  } else if (
    data.valueOffsets instanceof Int32Array &&
    data.values instanceof Uint8Array
  ) {
    const offsets = data.valueOffsets;
    const bytes = Buffer.from(
      data.values.buffer,
      data.values.byteOffset,
      data.values.byteLength,
    );
    read = (row) => {
      const end = offsets[row + 1];
      const start = offsets[row];
      let hash = 0x811c9dc5;
      for (let index = start; index < end; index++) {
        const byte = bytes[index];
        if (byte >= 128) {
          return valueHash(bytes.toString('utf8', start, end));
        }
        hash = Math.imul(hash ^ byte, 0x01000193);
      }
      return hash;
    };
  } else if (
    data.type.children?.length === 2 &&
    data.type.children[0].name === 'score' &&
    data.type.children[1].name === 'label'
  ) {
    const score = hashes(data.children[0]);
    const label = hashes(data.children[1]);
    read = (row) => Math.imul(score(row), 31) + label(row);
  } else {
    throw new Error(`Unsupported physical Arrow type ${data.type}`);
  }
  return data.nullCount
    ? (row) => (valid(data, row) ? read(row) : 0x76ef1a23)
    : read;
}

function foldColumn(state, length, column) {
  const ints = intValues(column);
  const nullable = column.nullCount !== 0;
  if (ints) {
    for (let row = 0; row < length; row++) {
      const value =
        !nullable || valid(column, row)
          ? Math.imul(ints[row], 0xa193d31f)
          : 0x76ef1a23;
      state[row] = Math.imul(state[row] ^ value, 0x01000193);
    }
    return;
  }
  if (
    column.valueOffsets instanceof Int32Array &&
    column.values instanceof Uint8Array &&
    isAscii(column.values)
  ) {
    const { valueOffsets, values } = column;
    for (let row = 0; row < length; row++) {
      let value = 0x76ef1a23;
      if (!nullable || valid(column, row)) {
        value = 0x811c9dc5;
        const end = valueOffsets[row + 1];
        for (let index = valueOffsets[row]; index < end; index++) {
          value = Math.imul(value ^ values[index], 0x01000193);
        }
      }
      state[row] = Math.imul(state[row] ^ value, 0x01000193);
    }
    return;
  }
  const read = hashes(column);
  for (let row = 0; row < length; row++) {
    state[row] = Math.imul(state[row] ^ read(row), 0x01000193);
  }
}

export function checksumArrowBatch(
  result,
  batch,
  projection,
  idIndex,
  scratch,
) {
  const data = batch.data.children;
  const length = batch.numRows;
  assert.equal(data.length, projection.length);
  for (const [index, name] of projection.entries()) {
    assert.equal(batch.schema.fields[index].name, name);
  }
  const ids = intValues(data[idIndex]);
  assert(
    ids && data[idIndex].nullCount === 0,
    'Expected required 32-bit row IDs',
  );
  let idSum = 0;
  let valueSum = 0;
  if (data.length === 1) {
    for (let row = 0; row < length; row++) {
      const id = ids[row];
      idSum += Math.imul(id, 0x9e3779b1) >>> 0;
      valueSum += Math.imul(id ^ Math.imul(id, 0xa193d31f), 0x01000193) >>> 0;
    }
  } else if (data.length === 2) {
    const [left, right] = data.map(hashes);
    for (let row = 0; row < length; row++) {
      const id = ids[row];
      idSum += Math.imul(id, 0x9e3779b1) >>> 0;
      const first = Math.imul(id ^ left(row), 0x01000193);
      valueSum += Math.imul(first ^ right(row), 0x01000193) >>> 0;
    }
  } else {
    const state = scratch?.length >= length ? scratch : new Int32Array(length);
    state.set(ids.subarray(0, length));
    for (const column of data) {
      foldColumn(state, length, column);
    }
    for (let row = 0; row < length; row++) {
      idSum += Math.imul(ids[row], 0x9e3779b1) >>> 0;
      valueSum += state[row] >>> 0;
    }
  }
  result[0] += length;
  result[1] += idSum;
  result[2] += valueSum;
}
