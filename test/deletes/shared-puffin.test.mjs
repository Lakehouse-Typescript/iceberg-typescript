import assert from 'node:assert/strict';
import { test } from 'node:test';
import { scanRangeOpeners } from '../../dist/io/files/file-io.js';
import { migratePositionDeletes } from '../../dist/write/delete/vectors.js';
import { PositionSet } from '../../dist/deletes/position-set.js';
import { puffinVectorBlob } from '../../dist/deletes/puffin-vector.js';
import {
  writeDeletionVectorPuffin,
} from '../../dist/deletes/write-vector-puffin.js';
import {
  colocatedPuffinReader,
  readVector,
  readVectorGroup,
} from '../../dist/scan/delete-files/vectors.js';

test('reads a shared large Puffin footer once per scan', async () => {
  const vectors = Array.from({ length: 800 }, (_, index) => ({
    path: `file:///warehouse/data/file-${index}.parquet`,
    positions: [BigInt(index)],
  }));
  const { bytes, blobs } = writeDeletionVectorPuffin(vectors);
  assert.ok(bytes.length > 64 * 1024);
  const files = blobs.map(({ offset, length, cardinality }, index) => ({
    path: 'file:///warehouse/deletes.puffin',
    format: 'PUFFIN',
    fileSize: BigInt(bytes.length),
    contentOffset: offset,
    contentSize: length,
    recordCount: cardinality,
    referencedDataFile: vectors[index].path,
  }));
  const reads = [];
  const io = {
    async read() {
      throw new Error('Unexpected whole-file read');
    },
    async size() {
      return BigInt(bytes.length);
    },
    async readRange(_path, offset, length) {
      reads.push([offset, length]);
      return bytes.subarray(Number(offset), Number(offset) + length);
    },
  };
  const tasks = files.map((file) => ({ deletes: [{ file }] }));
  const reader = colocatedPuffinReader(
    io,
    undefined,
    bytes.length,
    undefined,
    tasks,
  );
  for (const [index, file] of files.entries()) {
    const vector = await readVector(io, file, undefined, bytes.length, reader);
    assert.equal(vector.has(BigInt(index)), true);
  }
  assert.equal(
    reads.filter(([offset, length]) => offset === 0n && length === 4).length,
    1,
  );
  assert.equal(
    reads.filter(
      ([offset, length]) =>
        offset === BigInt(bytes.length - 12) && length === 12,
    ).length,
    1,
  );
});

test('indexes large Puffin blob lists for repeated lookups', () => {
  let accesses = 0;
  const blobs = new Proxy(
    Array.from({ length: 1000 }, (_, index) => ({
      type: 'deletion-vector-v1',
      offset: BigInt(index + 4),
      length: 1n,
      properties: { 'referenced-data-file': `file-${index}`, cardinality: '1' },
    })),
    {
      get(target, key, receiver) {
        if (typeof key === 'string' && /^\d+$/.test(key)) {
          accesses++;
        }
        return Reflect.get(target, key, receiver);
      },
    },
  );
  const puffin = { blobs };
  for (let index = 0; index < blobs.length; index++) {
    assert.equal(
      puffinVectorBlob(puffin, {
        path: 'deletes.puffin',
        contentOffset: BigInt(index + 4),
        contentSize: 1n,
        recordCount: 1n,
      }).reference,
      `file-${index}`,
    );
  }
  assert.ok(accesses < blobs.length * 3);
});

test('merges interleaved vectors with one footer read per container', async () => {
  const rounds = [];
  const containers = new Map();
  const reads = new Map();
  for (let i = 0; i < 10; i++) {
    const path = 'deletes-' + i + '.puffin';
    const vectors = Array.from({ length: i === 0 ? 400 : 2 }, (_, j) => ({
      path: 'data-' + i + '-' + j + '.parquet',
      positions: [0n, 1n],
    }));
    const { bytes, blobs } = writeDeletionVectorPuffin(vectors);
    if (i === 0) {
      assert.ok(bytes.length > 64 * 1024);
    }
    containers.set(path, bytes);
    reads.set(path, []);
    for (const [j, blob] of blobs.entries()) {
      const file = {
        path, format: 'PUFFIN', fileSize: BigInt(bytes.length),
        contentOffset: blob.offset, contentSize: blob.length,
        recordCount: blob.cardinality, referencedDataFile: vectors[j].path,
      };
      (rounds[j] ??= []).push([vectors[j].path, {
        task: { file: { recordCount: 4n }, deletes: [{ file }] },
        values: PositionSet.from([1n, 2n]),
      }]);
    }
  }
  const io = {
    async read() { assert.fail('unexpected whole-file read'); },
    async readRange(path, offset, length) {
      reads.get(path).push([Number(offset), length]);
      return containers.get(path).subarray(
        Number(offset),
        Number(offset) + length,
      );
    },
  };
  const positions = new Map(rounds.flat());
  const removed = await migratePositionDeletes(io, {}, positions, {});
  assert.equal(removed.length, positions.size);
  for (const { values } of positions.values()) {
    assert.deepEqual([...values], [0n, 1n, 2n]);
    assert.equal(values.size, 3);
    assert.equal(values.max, 2n);
  }
  for (const [path, bytes] of containers) {
    const footerSize = bytes.readUInt32LE(bytes.length - 12) + 4;
    const start = bytes.length - 12 - footerSize;
    assert.deepEqual(reads.get(path).filter(([offset]) => offset >= start), [
      [bytes.length - 12, 12], [start, footerSize],
    ]);
  }
});

test('closes the shared local reader on cancellation and invalid targets', async () => {
  const { bytes, blobs } = writeDeletionVectorPuffin([
    { path: 'a', positions: [0n] },
    { path: 'b', positions: [1n] },
  ]);
  const group = blobs.map((blob, i) => ({
    file: {
      path: 'shared.puffin', fileSize: BigInt(bytes.length), format: 'PUFFIN',
      contentOffset: blob.offset, contentSize: blob.length,
      recordCount: blob.cardinality, referencedDataFile: i ? 'wrong' : 'a',
    },
  }));
  let opens = 0;
  let closes = 0;
  const io = {};
  scanRangeOpeners.set(io, async () => {
    opens++;
    return {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
      async close() { closes++; },
    };
  });
  const controller = new AbortController();
  await assert.rejects(
    readVectorGroup(io, group, controller.signal, () => controller.abort()),
    { name: 'AbortError' },
  );
  assert.equal(closes, 1);
  await assert.rejects(
    readVectorGroup(io, group, undefined, () => {}),
    /references a different data file/,
  );
  assert.equal(opens, 2);
  assert.equal(closes, 2);
});

test('checks size and encryption metadata before sharing a vector reader', async () => {
  const { bytes, blobs } = writeDeletionVectorPuffin([
    { path: 'a', positions: [0n] },
    { path: 'b', positions: [1n] },
  ]);
  const file = {
    path: 'shared.puffin', format: 'PUFFIN', fileSize: BigInt(bytes.length),
    contentOffset: blobs[0].offset, contentSize: blobs[0].length,
    recordCount: 1n, referencedDataFile: 'a',
  };
  const io = {
    async size() { return BigInt(bytes.length); },
    async readRange(_path, offset, length) {
      return bytes.subarray(Number(offset), Number(offset) + length);
    },
  };
  for (const change of [
    { fileSize: file.fileSize + 1n },
    { keyMetadata: Uint8Array.of(1) },
  ]) {
    const second = {
      ...file, ...change, referencedDataFile: 'b',
      contentOffset: blobs[1].offset, contentSize: blobs[1].length,
    };
    let consumed = 0;
    await assert.rejects(
      readVectorGroup(io, [{ file }, { file: second }], undefined, () => {
        consumed++;
      }),
    );
    assert.equal(consumed, 1);
  }
});
