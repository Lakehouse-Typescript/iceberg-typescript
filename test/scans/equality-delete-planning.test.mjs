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
