import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { readPositionDeletes, readVector } from '../../dist/scan/deletes.js';

const id = { id: 1, name: 'id', type: 'long', required: true };
const source = { id: 2, name: 'p', type: 'int', required: true };
const schema = (fields) => ({ type: 'struct', 'schema-id': 0, fields });
const partitionSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'p', transform: 'identity' },
  ],
};
const wide = 3_000_000_000n;
const byId = (a, b) => Number(a.id - b.id);

for (const [formatVersion, retainIntSchema] of [
  [2, false],
  [3, false],
  [2, true],
  [3, true],
]) {
  test(`v${formatVersion} rewrites deletes with ${retainIntSchema
    ? 'the int schema retained' : 'both partition schemas expired'}`, async (
    t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-rewrite-historical-deletes-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    let table = await LocalTable.create(directory, schema([id, source]), {
      formatVersion: 2,
      partitionSpec,
      properties: { 'commit.manifest-merge.enabled': 'false' },
    });
    table = await table.append([1n, 2n].map((id) => ({ id, p: 7 })));
    const [old] = await table.planFiles();
    if (retainIntSchema) {
      table = await table.setRef(
        'old-int',
        selectSnapshot(table.metadata)['snapshot-id'],
        'tag',
      );
    }
    table = await table.deletePositions([
      { path: old.file.path, position: 0n },
    ]);
    table = await table.updateSchema(schema([id, { ...source, type: 'long' }]));
    table = await table.append([
      { id: 3n, p: 7n },
      { id: 4n, p: 7n },
      { id: 5n, p: wide },
      { id: 6n, p: wide },
    ]);
    const promoted = (await table.planFiles()).filter(
      (task) => task.file.path !== old.file.path,
    );
    table = await table.deletePositions(
      promoted.map((task) => ({ path: task.file.path, position: 0n })),
    );

    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema(schema([id]));
    if (formatVersion === 3) {
      table = await table.upgrade(3);
    }
    table = await table.append([{ id: 7n }]);
    table = await table.expireSnapshots({
      olderThan: Number.MAX_SAFE_INTEGER,
      retainLast: 1,
    });
    const metadata = structuredClone(table.metadata);
    // Catalog expiration may discard schemas that none of the retained
    // snapshots name.
    const retained = new Set(
      metadata.snapshots.map((snapshot) => snapshot['schema-id']),
    );
    metadata.schemas = metadata.schemas.filter((schema) =>
      retained.has(schema['schema-id']),
    );
    assert.deepEqual(
      metadata.schemas.map(
        (schema) => schema.fields.find((field) => field.id === source.id)?.type,
      ),
      retainIntSchema ? ['int', undefined] : [undefined],
    );
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await LocalTable.open(directory);

    const previousSnapshot = selectSnapshot(table.metadata)['snapshot-id'];
    const scan = async (table, options) =>
      (await Array.fromAsync(table.scan(options))).sort(byId);
    const lineage = formatVersion === 3 ? { lineage: true } : {};
    const expected = await scan(table, lineage);
    assert.deepEqual(
      expected.map((row) => row.id),
      [2n, 4n, 6n, 7n],
    );
    if (formatVersion === 3) {
      assert.ok(expected.every((row) => typeof row._row_id === 'bigint'));
    }
    const previous = (await table.planFiles()).filter(
      (task) => task.deletes.length,
    );
    assert.deepEqual(
      new Set(previous.map((task) => task.file.partition.p)),
      new Set([7, 7n, wide]),
    );
    assert.deepEqual(
      new Set(previous.map((task) => task.specId)),
      new Set([0]),
    );
    const oldDeletes = new Set(
      previous.flatMap((task) => task.deletes.map((item) => item.file.path)),
    );

    table = await table.rewritePositionDeleteFiles({
      selection: { rewriteAll: true },
    });
    const sequence = selectSnapshot(table.metadata)['sequence-number'];
    const planned = new Map(
      (await table.planFiles()).map((task) => [task.file.path, task]),
    );
    for (const original of previous) {
      const path = original.file.path;
      assert.equal(planned.get(path).deletes.length, 1);
      const [replacement] = planned.get(path).deletes;
      assert.equal(oldDeletes.has(replacement.file.path), false);
      assert.equal(replacement.file.partition.p, original.file.partition.p);
      assert.equal(replacement.file.referencedDataFile, path);
      assert.equal(replacement.fileSequenceNumber, sequence);
      if (formatVersion === 2) {
        assert.equal(replacement.file.format, 'PARQUET');
        assert.deepEqual(
          await readPositionDeletes(localFileIO, replacement.file),
          new Map([[path, new Set([0n])]]),
        );
        const matching = previous.filter(
          (task) =>
            String(task.file.partition.p) === String(original.file.partition.p),
        );
        const newest = matching.reduce((latest, task) => {
          const candidate = task.deletes[0].dataSequenceNumber;
          return candidate > latest ? candidate : latest;
        }, 0n);
        assert.equal(replacement.dataSequenceNumber, newest);
      } else {
        assert.equal(replacement.file.format, 'PUFFIN');
        assert.deepEqual(
          [...(await readVector(localFileIO, replacement.file)).positions()],
          [0n],
        );
        assert.equal(
          replacement.dataSequenceNumber,
          original.deletes[0].dataSequenceNumber,
        );
      }
    }
    assert.deepEqual(await scan(table, lineage), expected);
    assert.deepEqual(
      await scan(table, { ...lineage, snapshotId: previousSnapshot }),
      expected,
    );
  });
}
