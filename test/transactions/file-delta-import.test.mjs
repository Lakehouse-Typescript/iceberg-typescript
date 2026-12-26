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
import { localFileLocation } from '../../dist/metadata/location.js';
import { encodeSingleValue } from '../../dist/metrics/index.js';
import { encodeOrc } from '../../dist/orc/write/index.js';
import { positionSchema } from '../../dist/scan/deletes.js';
import { importedDeletePartition }
  from '../../dist/write/file-delta/delete-descriptor.js';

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

async function fixture(t, formatVersion = 2) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-delete-import-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const table = await LocalTable.create(directory, schema, {
    formatVersion,
    properties: { 'commit.retry.min-wait-ms': '0' },
  });
  async function write(name, rows, fields = schema, format = 'AVRO') {
    const filename = name + '.' + format.toLowerCase();
    const path = pathToFileURL(join(directory, filename));
    const bytes = writers[format](fields, rows);
    await writeFile(path, bytes);
    return {
      path: localFileLocation(join(directory, filename)),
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

test('rejects invalid imported delete-file metadata', async (t) => {
  const { table, write } = await fixture(t);
  const file = positions(await write(
    'invalid', [{ file_path: 'file:///data.parquet', pos: 0n }], positionSchema,
  ));
  const invalid = [
    [{ ...file, content: FileContent.Data }, /requires position or equality/],
    [{ ...file, recordCount: -1 }, /Invalid imported delete file length/],
    [{ ...file, fileSize: file.fileSize + 1 }, /Invalid imported delete file/],
    [{ ...file, contentOffset: 0 }, /Only deletion vectors use blob offsets/],
    [{ ...file, equalityIds: [1] }, /cannot contain equality field IDs/],
    [{ ...file, keyMetadata: Uint8Array.of(1) }, /Invalid delete key metadata/],
    [{ ...file, format: 'UNKNOWN' }, /Unsupported delete file format/],
  ];
  for (const [index, [descriptor, error]] of invalid.entries()) {
    await assert.rejects(
      table.rowDelta({ addDeleteFiles: [descriptor] }),
      error,
      `invalid descriptor ${index}`,
    );
  }
});

test('enforces imported position-delete formats for v3 and v4', async (t) => {
  for (const version of [3, 4]) {
    const { table, write } = await fixture(t, version);
    const file = positions(await write(
      `position-v${version}`,
      [{ file_path: 'file:///data.parquet', pos: 0n }],
      positionSchema,
    ));
    await assert.rejects(
      table.rowDelta({
        addDeleteFiles: [{ ...file, format: 'PARQUET' }],
      }),
      { icebergCode: 'UNSUPPORTED_FEATURE' },
    );
  }
});

test('requires byte key metadata on a v3 delete file', async (t) => {
  const { table, write } = await fixture(t, 3);
  const file = equality(await write('v3-equality', [{ id: 1 }]));
  await assert.rejects(
    table.rowDelta({
      addDeleteFiles: [{ ...file, keyMetadata: 'invalid' }],
    }),
    /Invalid delete key metadata/,
  );
});

test('normalizes imported delete partitions and validates their fields', async (
  t,
) => {
  const { table } = await fixture(t);
  const spec = {
    'spec-id': 0,
    fields: [{
      'source-id': 1,
      'field-id': 1000,
      name: 'id',
      transform: 'identity',
    }],
  };
  assert.deepEqual(
    importedDeletePartition(table.metadata, spec, { id: 7 }, {}),
    { id: 7 },
  );
  assert.throws(
    () => importedDeletePartition(table.metadata, spec, { other: 7 }, {}),
    /Unexpected delete partition field/,
  );
  assert.throws(
    () => importedDeletePartition(table.metadata, spec, {}, {}),
    /Missing delete partition field id/,
  );

  const voidSpec = {
    ...spec,
    fields: [{ ...spec.fields[0], transform: 'void' }],
  };
  assert.deepEqual(
    importedDeletePartition(table.metadata, voidSpec, {}, {}),
    { id: null },
  );
  assert.throws(
    () => importedDeletePartition(table.metadata, voidSpec, { id: 7 }, {}),
    /Void partition field id must be null/,
  );

  const layout = {
    schema: table.metadata.schemas[0],
    types: new Map(),
  };
  assert.throws(
    () => importedDeletePartition(
      table.metadata, spec, {}, {}, layout,
    ),
    /Missing delete partition field id/,
  );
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

for (const format of Object.keys(writers)) {
  test(`v2 checks the sequence of every ${format} position delete target`,
    async (t) => {
      const { table, write } = await fixture(t);
      const a = await write('a', [{ id: 1 }, { id: 2 }]);
      const b = await write('b', [{ id: 3 }, { id: 4 }]);
      const base = await table.appendFiles([a]);
      const file = positions(await write('deletes', [
        { file_path: a.path, pos: 0n },
        { file_path: b.path, pos: 0n },
      ], positionSchema, format));
      const apply = (dataSequenceNumber) => base.rowDelta({
        addDataFiles: [b],
        addDeleteFiles: [{ ...file, dataSequenceNumber }],
      });

      await assert.rejects(apply(1n), {
        icebergCode: 'INVALID_ARGUMENT',
        message: /Position delete sequence .*predates.*b\.avro/,
      });
      assert.equal(
        (await base.refresh()).metadataLocation, base.metadataLocation,
      );
      assert.deepEqual(await ids(await apply(2n)), [2, 4]);
    });
}

test('v2 checks inherited position delete sequences during trusted rewrites',
  async (t) => {
    const { table, write } = await fixture(t);
    const rows = [{ id: 1 }, { id: 2 }];
    const base = await table.append(rows);
    const [{ file }] = await base.planFiles();
    const deleted = await base.deletePositions([
      { path: file.path, position: 0n },
    ]);
    const [{ deletes: [original] }] = await deleted.planFiles();
    const replacement = await write('replacement', rows);
    const deletion = positions(await write('deletes', [
      { file_path: replacement.path, pos: 0n },
    ], positionSchema));
    const rewrite = (descriptor) => deleted.rewriteFiles({
      removeDataFiles: [file.path],
      removeDeleteFiles: [original.file.path],
      addDataFiles: [replacement],
      addDeleteFiles: [descriptor],
    }, {
      validateFromSnapshot: deleted.metadata['current-snapshot-id'],
      trustRewrittenRows: true,
    });

    await assert.rejects(rewrite(deletion), {
      icebergCode: 'INVALID_ARGUMENT',
      message: /Position delete sequence .*predates.*replacement\.avro/,
    });
    const reopened = await deleted.refresh();
    assert.equal(reopened.metadataLocation, deleted.metadataLocation);
    assert.deepEqual(await ids(reopened), [2]);
    const updated = await rewrite({ ...deletion, dataSequenceNumber: 3n });
    assert.deepEqual(await ids(updated), [2]);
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
