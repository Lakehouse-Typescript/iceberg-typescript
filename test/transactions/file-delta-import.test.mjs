import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { FileContent } from '../../dist/entrypoints/manifests.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeSingleValue } from '../../dist/metrics/index.js';
import { encodeOrc } from '../../dist/orc/write/index.js';
import { positionSchema } from '../../dist/scan/deletes.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const writers = {
  AVRO: encodeRows,
  PARQUET: encodeParquet,
  ORC: (schema, rows) => encodeOrc(schema, rows).bytes,
};

async function fixture(t) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-delete-import-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const table = await LocalTable.create(directory, schema, {
    formatVersion: 2,
    properties: { 'commit.retry.min-wait-ms': '0' },
  });
  async function write(name, rows, fields = schema, format = 'AVRO') {
    const filename = name + '.' + format.toLowerCase();
    const path = pathToFileURL(join(directory, filename));
    const bytes = writers[format](fields, rows);
    await writeFile(path, bytes);
    return {
      path: path.href,
      format,
      recordCount: rows.length,
      fileSize: bytes.length,
    };
  }
  return { table, write };
}

const ids = async (table) =>
  (await Array.fromAsync(table.scan()))
    .map((row) => row.id)
    .sort((a, b) => a - b);
const equality = (file) => ({
  ...file,
  content: FileContent.EqualityDeletes,
  equalityIds: [1],
});
const positions = (file) => ({
  ...file,
  content: FileContent.PositionDeletes,
});

for (const format of Object.keys(writers)) {
  test(`imports ${format} equality deletes with safe bounds and counts`, async (
    t) => {
    const { table, write } = await fixture(t);
    const base = await table.append([{ id: 1 }, { id: 2 }]);
    const file = equality(await write('eq', [{ id: 1 }], schema, format));
    const bounds = new Map([[1, encodeSingleValue('int', 99)]]);
    const descriptor = {
      ...file,
      lowerBounds: bounds,
      upperBounds: bounds,
      sortOrderId: 999,
      nullCounts: new Map([[1, 0n]]),
      valueCounts: new Map([[1, 1n]]),
    };
    await assert.rejects(
      base.rowDelta({ addDeleteFiles: [{ ...descriptor, recordCount: 0 }] }),
      /has 1 records, expected 0/,
    );
    assert.equal(
      (await base.refresh()).metadataLocation, base.metadataLocation,
    );
    const deleted = await base.rowDelta({ addDeleteFiles: [descriptor] });
    assert.deepEqual(await ids(deleted), [2]);
    const [{ deletes: [{ file: added }] }] = await deleted.planFiles();
    assert.equal(added.recordCount, 1n);
    assert.equal(added.sortOrderId, null);
    assert.ok(added.lowerBounds == null && added.upperBounds == null);
  });
}

test('v2 equality delete imports omit an unchecked table sort order', async (t) => {
  const { table, write } = await fixture(t);
  const sorted = await table.updateSortOrder([{
    'source-id': 1, transform: 'identity',
    direction: 'asc', 'null-order': 'nulls-last',
  }]);
  const base = await sorted.append([{ id: 1 }, { id: 2 }, { id: 3 }]);
  const file = equality(await write('descending', [{ id: 2 }, { id: 1 }]));
  const deleted = await base.rowDelta({
    addDeleteFiles: [{ ...file, sortOrderId: 1 }],
  });
  const [{ deletes: [{ file: added }] }] = await deleted.planFiles();
  assert.equal(added.sortOrderId, null);
  assert.deepEqual(await ids(deleted), [3]);
});

test('v2 validates imported position count, file order, and ordinal order',
  async (t) => {
    const { table, write } = await fixture(t);
    const a = await write('a', [{ id: 1 }, { id: 2 }]);
    const b = await write('b', [{ id: 3 }, { id: 4 }]);
    const base = await table.appendFiles([a, b]);
    const entry = (file, pos) => ({ file_path: file.path, pos });
    const invalid = [
      [[entry(a, 0n)], { recordCount: 0 }, /has 1 records, expected 0/],
      [[entry(b, 0n), entry(a, 0n)], {}, /ordered by path and position/],
      [[entry(a, 1n), entry(a, 0n)], {}, /ordered by path and position/],
    ];
    for (const [index, [rows, override, error]] of invalid.entries()) {
      const file = positions(await write('bad-' + index, rows, positionSchema));
      await assert.rejects(
        base.rowDelta({ addDeleteFiles: [{ ...file, ...override }] }),
        error,
      );
      assert.equal(
        (await base.refresh()).metadataLocation, base.metadataLocation,
      );
    }
    const file = positions(
      await write('valid', [entry(a, 0n)], positionSchema),
    );
    const pathBounds = new Map([[
      positionSchema.fields[0].id, encodeSingleValue('string', b.path),
    ]]);
    const deleted = await base.rowDelta({
      addDeleteFiles: [{
        ...file,
        lowerBounds: pathBounds,
        upperBounds: pathBounds,
        sortOrderId: 999,
      }],
    });
    assert.deepEqual(await ids(deleted), [2, 3, 4]);
    const target = (await deleted.planFiles()).find(
      ({ file }) => file.path === a.path,
    );
    assert.equal(target.deletes[0].file.referencedDataFile, a.path);
    assert.ok(target.deletes[0].file.sortOrderId == null);
  });

test('rejects the same physical file across v2 data and delete imports',
  async (t) => {
    const { table, write } = await fixture(t);
    const file = await write('shared name', [{ id: 1 }]);
    const alias = { ...file, path: fileURLToPath(file.path) };
    await assert.rejects(
      table.rowDelta({
        addDataFiles: [file],
        addDeleteFiles: [equality(alias)],
      }),
      /already live or repeated/,
    );
    const data = await table.appendFiles([file]);
    await assert.rejects(
      data.rowDelta({ addDeleteFiles: [equality(alias)] }),
      /already live or repeated/,
    );

    const futureDelete = await write('future-delete', [{ id: 1 }]);
    const racing = (async function* () {
      yield futureDelete;
      await data.rowDelta({ addDeleteFiles: [equality(futureDelete)] });
    })();
    await assert.rejects(data.appendFiles(racing), /already live/);
    const deleted = await data.refresh();
    assert.deepEqual(await ids(deleted), []);
    await assert.rejects(
      deleted.rowDelta({ addDataFiles: [futureDelete] }),
      /already live/,
    );
    await assert.rejects(deleted.appendFiles([futureDelete]), /already live/);

    const concurrent = await write('concurrent-data', [{ id: 2 }]);
    const latest = await deleted.appendFiles([concurrent]);
    await assert.rejects(
      deleted.rowDelta({
        addDeleteFiles: [equality(concurrent)],
      }, { retries: 1 }),
      /already live or repeated/,
    );
    assert.equal(
      (await latest.refresh()).metadataLocation, latest.metadataLocation,
    );
  });
