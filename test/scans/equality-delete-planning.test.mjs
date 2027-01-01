import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from 'iceberg-typescript/table';
import { FileContent } from '../../dist/manifests/wire.js';
import { encodeSingleValue } from '../../dist/metrics/bounds-values.js';
import { EqualityDeleteMetrics } from
  '../../dist/scan/metadata/equality-metrics.js';
import { ScanDeleteIndex } from '../../dist/scan/planning/delete-index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: false },
    { id: 2, name: 'name', type: 'string', required: false },
  ],
};

test('plans sparse global deletes without comparing every pair of files',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-delete-planning-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const table = await LocalTable.create(root, schema, { formatVersion: 2 });
    const rows = Array.from({ length: 256 }, (_, i) => ({
      id: 2n ** 60n + BigInt(i), name: null,
    }));
    const data = await table.append(rows, {
      format: 'avro', maxRowsPerFile: 2,
    });
    const keys = Array.from({ length: 128 }, (_, i) => ({
      id: rows[(i * 74) % rows.length].id,
    }));
    await data.deleteEqual(['id'], keys, { format: 'avro', maxRowsPerFile: 1 });
    const opened = await LocalTable.open(root);
    const check = t.mock.method(EqualityDeleteMetrics.prototype, 'mightMatch');
    const tasks = await opened.planFiles();
    assert.equal(tasks.length, keys.length);
    assert.ok(tasks.every(({ deletes }) => deletes.length === 1));
    assert.ok(check.mock.callCount() < 4 * keys.length);
    check.mock.restore();
    assert.deepEqual(
      await Array.fromAsync(opened.scan({}, tasks)),
      rows.filter((_, i) => i % 2 === 1),
    );
  });

test('prunes disjoint nested equality keys and keeps null parent matches',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-nested-delete-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const shape = {
      ...schema,
      fields: [schema.fields[0], {
        id: 2, name: 'profile', required: false,
        type: {
          type: 'struct',
          fields: [{ id: 3, name: 'key', type: 'int', required: true }],
        },
      }],
    };
    let table = await LocalTable.create(root, shape, { formatVersion: 2 });
    table = await table.append([
      { id: 0n, profile: null },
      { id: 1n, profile: { key: 2 } },
      { id: 2n, profile: { key: 7 } },
      { id: 3n, profile: { key: 30 } },
    ], { format: 'avro', maxRowsPerFile: 1 });
    table = await table.deleteEqual(['profile.key'], [
      { profile: null }, { profile: { key: 7 } },
    ], { format: 'avro' });
    const tasks = await table.planFiles();
    const files = new Map(tasks.map((task) =>
      [task.file.lowerBounds.get(1).readBigInt64LE(), task],
    ));
    const count = (id) => files.get(id).deletes.length;
    assert.deepEqual([0n, 1n, 2n, 3n].map(count), [1, 0, 1, 0]);
    const rows = await Array.fromAsync(table.scan({ columns: ['id'] }, tasks));
    assert.deepEqual(rows.map((row) => row.id).sort(), [1n, 3n]);
    const data = files.get(1n).file;
    const deletion = files.get(0n).deletes[0].file;
    const metrics = new EqualityDeleteMetrics(shape, new Set());
    assert.equal(metrics.mightMatch(data, deletion), false);
    for (const incomplete of [
      { nullCounts: null }, { valueCounts: new Map([[3, 0n]]) },
      { tightStats: false }, { lowerBounds: null, upperBounds: null },
    ]) {
      assert.ok(metrics.mightMatch({ ...data, ...incomplete }, deletion));
    }
    const promoted = new EqualityDeleteMetrics(shape, new Set([3]));
    assert.ok(promoted.mightMatch(data, deletion));
  });

function file(path, lower, upper, options = {}) {
  const bound = (value) => new Map([[1, encodeSingleValue('long', value)]]);
  return {
    specId: 1,
    dataSequenceNumber: 4n,
    file: {
      path, partition: { p: 1 }, format: 'AVRO',
      content: FileContent.EqualityDeletes, equalityIds: [1],
      recordCount: 2n, valueCounts: new Map([[1, 2n]]),
      nullCounts: new Map([[1, 0n]]),
      lowerBounds: bound(lower), upperBounds: bound(upper),
      ...options,
    },
  };
}

test('preserves overlapping ranges, null matches and mixed delete order',
  async () => {
    const index = new ScanDeleteIndex(new Set(), schema, () => new Set());
    const nullCounts = new Map([[1, 1n]]);
    const position = {
      content: FileContent.PositionDeletes, equalityIds: null,
    };
    const data = file('data', 44n, 46n, {
      content: FileContent.Data, equalityIds: null, nullCounts,
    });
    data.dataSequenceNumber = 3n;
    const sameSequence = file('same', 45n, 45n);
    sameSequence.dataSequenceNumber = 3n;
    const entries = [
      file('right', 46n, 48n),
      file('path', 0n, 0n, { ...position, referencedDataFile: 'data' }),
      file('wide', 31n, 44n),
      sameSequence,
      file('unknown', 1n, 1n, { valueCounts: null }),
      file('left', 42n, 44n),
      file('nullable', 0n, 0n, { nullCounts }),
      file('position', 0n, 0n, position),
      file('other key', 0n, 0n, { equalityIds: [2] }),
      file('loose', 1n, 1n, { tightStats: false }),
      file('invalid', 10n, 1n),
    ];
    for (let i = 0; i < 128; i++) {
      const id = BigInt((i * 37) % 128);
      entries.push(file(String(id), id, id));
    }
    for (const entry of entries) {
      index.add(entry);
    }
    await index.prepareEquality();
    const paths = (task) => index.forData(task).map(({ file }) => file.path);
    const expected = [
      'right', 'path', 'wide', 'unknown', 'left', 'nullable', 'position',
      'other key', 'loose', 'invalid', '46', '44', '45',
    ];
    assert.deepEqual(paths(data), expected, 'initial lookup');
    assert.deepEqual(paths(data), expected, 'indexed lookup');
    assert.deepEqual(paths({
      ...data, file: { ...data.file, nullCounts: null },
    }), entries.filter((entry) => entry !== sameSequence)
      .map(({ file }) => file.path));
  });

test('wide delete intervals keep sparse probes selective in manifest order',
  () => {
    const metrics = new EqualityDeleteMetrics(schema, new Set());
    const deletes = [
      file('wide', -1n, 2000n),
      file('nested', 20n, 800n),
      file('unknown', 0n, 0n, { valueCounts: null }),
      file('nullable', 0n, 1n, { nullCounts: new Map([[1, 1n]]) }),
    ];
    for (let i = 0; i < 1024; i++) {
      const key = BigInt((i * 37) % 1024);
      deletes.push(file(String(key), key, key));
    }
    const entries = deletes.map((deletion, order) => ({
      deletion, order, applicableThrough: 3n,
    }));
    const lookup = metrics.indexRanges(entries);
    assert.ok(lookup);
    for (const key of [-2n, -1n, 0n, 20n, 798n, 800n, 801n, 1023n, 2001n]) {
      const data = file('data', key, key + 2n, {
        content: FileContent.Data, equalityIds: null,
      }).file;
      const candidates = lookup(data, entries.length);
      assert.ok(candidates && candidates.length <= 7);
      const matching = (list) => list
        .filter(({ deletion }) => metrics.mightMatch(data, deletion.file))
        .map(({ order }) => order);
      assert.deepEqual(matching(candidates), matching(entries));
    }
    const broad = file('data', 0n, 2000n).file;
    assert.equal(lookup(broad, entries.length), undefined);
    assert.equal(lookup(file('short', 33n, 33n).file, 8), undefined);
  });
