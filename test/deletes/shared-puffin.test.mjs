import assert from 'node:assert/strict';
import { test } from 'node:test';
import { puffinVectorBlob } from '../../dist/deletes/puffin-vector.js';
import {
  writeDeletionVectorPuffin,
} from '../../dist/deletes/write-vector-puffin.js';
import {
  colocatedPuffinReader,
  readVector,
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
