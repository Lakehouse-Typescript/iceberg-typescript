import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { RestCatalog, stringifyIcebergJson } from '../../dist/index.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import {
  decodeVariant,
  encodeVariant,
  variantScalar,
} from '../../dist/entrypoints/variant.js';
import { encodeOrc } from '../../dist/orc/write/index.js';
import { FileContent } from '../../dist/entrypoints/manifests.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { writeDeletionVectorPuffin } from '../../dist/entrypoints/puffin.js';
import { localFileIO } from '../../dist/io/local/file-io.js';
import { prepareFileDelta } from '../../dist/write/file-delta/prepare.js';
import { prepareEqualityDelete } from '../../dist/write/delete/equality.js';
import { rebaseRowChange } from '../../dist/write/rows/change-rebase.js';
import {
  positionDeleteSchema, positionSchema,
} from '../../dist/scan/deletes.js';
import { lineageFields } from '../../dist/metadata/index.js';
import { decodeV4Manifest } from '../../dist/manifests/v4/codec.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ name: 'id', id: 1, type: 'int', required: true }],
};
const rows = async (table) =>
  (await Array.fromAsync(table.scan()))
    .map((row) => row.id)
    .sort((a, b) => a - b);
const head = (table) => selectSnapshot(table.metadata)['snapshot-id'];

async function fixture(t, formatVersion, properties, partitionSpec) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-file-delta-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const table = await LocalTable.create(dir, schema, {
    formatVersion,
    properties,
    partitionSpec,
  });
  async function data(name, values) {
    const path = pathToFileURL(join(dir, name + '.avro'));
    const bytes = encodeRows(
      schema,
      values.map((id) => ({ id })),
    );
    await writeFile(path, bytes);
    return {
      path: path.href,
      format: 'AVRO',
      fileSize: bytes.byteLength,
      recordCount: values.length,
    };
  }
  return { dir, table, data };
}

test('v3 file rewrites preserve visible rows and assigned lineage', async (t) => {
  const { table, dir } = await fixture(t, 3);
  const base = await table.append([{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }]);
  const [{ file }] = await base.planFiles();
  const vector = await base.deletePositions([
    { path: file.path, position: 0n },
  ]);
  const deleted = await vector.deleteEqual(['id'], [{ id: 2 }]);
  const visible = await Array.fromAsync(deleted.scan({ lineage: true }));
  async function write(name, records) {
    const path = join(dir, name + '.avro');
    const bytes = encodeRows({
      ...schema, fields: [...schema.fields, ...lineageFields([])],
    }, records);
    await writeFile(path, bytes);
    return { path, format: 'AVRO', fileSize: bytes.length,
      recordCount: records.length };
  }
  const compact = (addDataFiles) => deleted.rewriteFiles({
    removeDataFiles: [file.path], addDataFiles,
  }, { validateFromSnapshot: head(deleted) });
  const dropped = await write('dropped', visible.slice(1));
  const changed = await write('changed', [
    { ...visible[0], id: 99 }, visible[1],
  ]);
  for (const files of [[], [dropped], [changed]]) {
    await assert.rejects(compact(files), /must preserve every visible row/);
    assert.equal(head(await deleted.refresh()), head(deleted));
  }
  const deletion = (await deleted.planFiles())[0].deletes.find(({ file }) =>
    file.content === FileContent.EqualityDeletes);
  await assert.rejects(deleted.rewriteFiles({
    removeDeleteFiles: [deletion.file.path],
  }), /must preserve every visible row/);
  const packed = await compact([await write('packed', visible)]);
  const reopened = await LocalTable.open(packed.directory);
  assert.deepEqual(await Array.fromAsync(reopened.scan({ lineage: true })),
    visible);
});

test('v4 file rewrites preserve visible rows and lineage', async (t) => {
  const { table, dir } = await fixture(t, 4);
  const base = await table.append([{ id: 1 }, { id: 2 }, { id: 3 }]);
  const [{ file }] = await base.planFiles();
  const staleRows = await Array.fromAsync(base.scan({ lineage: true }));
  const deleted = await base.deletePositions([
    { path: file.path, position: 0n },
  ]);
  const visible = await Array.fromAsync(deleted.scan({ lineage: true }));
  const rewrite = (addDataFiles) => deleted.rewriteFiles({
    removeDataFiles: [file.path], addDataFiles,
  });
  await assert.rejects(rewrite([]), /must preserve every visible row/);
  async function write(name, records) {
    const path = join(dir, name + '.avro');
    const bytes = encodeRows({
      ...schema, fields: [...schema.fields, ...lineageFields([], 4)],
    }, records);
    await writeFile(path, bytes);
    return { path, format: 'AVRO', fileSize: bytes.length,
      recordCount: records.length };
  }
  const changed = await write('changed', [
    { ...visible[0], id: 99 }, visible[1],
  ]);
  const stale = await write('stale', staleRows);
  await assert.rejects(
    deleted.rewriteFiles({
      removeDataFiles: [file.path], addDataFiles: [stale],
    }, { trustRewrittenRows: true }),
    /New delete file may affect rewritten data/,
  );
  await assert.rejects(rewrite([changed]), /must preserve every visible row/);
  assert.equal(head(await deleted.refresh()), head(deleted));
  const packed = await rewrite([await write('packed', visible)]);
  assert.deepEqual(
    await Array.fromAsync(packed.scan({ lineage: true })), visible,
  );
});

test('v4 checks newly visible rows when an inherited delete is removed', async (
  t,
) => {
  const { table } = await fixture(t, 2);
  const base = await table.append([{ id: 1 }, { id: 2 }]);
  const deleted = await base.deleteEqual(['id'], [{ id: 1 }]);
  const upgraded = await (await deleted.upgrade(4)).append([{ id: 3 }]);
  const [{ file }] = (await upgraded.planFiles())
    .flatMap(({ deletes }) => deletes);
  const constrained = await upgraded.updateConstraints([{
    action: 'add',
    constraint: {
      type: 'check', name: 'no_one', enforced: true,
      expression: { type: 'gt', left: { type: 'reference', id: 1 }, right: 1 },
    },
  }]);
  await assert.rejects(
    constrained.rowDelta({ removeDeleteFiles: [file.path] }),
    /Constraint no_one would be violated/,
  );
  assert.deepEqual(await rows(await constrained.refresh()), [2, 3]);
  const withExistingViolation = await constrained.updateConstraints([
    { action: 'remove', name: 'no_one' },
    {
      action: 'add',
      constraint: {
        type: 'check', name: 'only_one', enforced: true,
        expression: {
          type: 'eq', left: { type: 'reference', id: 1 }, right: 1,
        },
      },
    },
  ]);
  const restored = await withExistingViolation.rowDelta({
    removeDeleteFiles: [file.path],
  });
  assert.deepEqual(await rows(restored), [1, 2, 3]);
});

test('v3 file rewrites compare Variant values independently of encoding',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-variant-rewrite-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { name: 'value', id: 2, type: 'variant', required: true },
      ],
    };
    const empty = await LocalTable.create(dir, definition, {
      formatVersion: 3,
    });
    const base = await empty.append([{ id: 1,
      value: encodeVariant({
        z: 2n, a: 1n, nested: [Buffer.of(7), 3n],
        scalar: variantScalar({ type: 'decimal', unscaled: 123n, scale: 2 }),
      }),
    }]);
    const [original] = await base.planFiles();
    const [row] = await Array.fromAsync(base.scan({ lineage: true }));
    const value = encodeVariant({
      a: 1n, z: 2n, nested: [Buffer.of(7), 3n],
      scalar: variantScalar({ type: 'decimal', unscaled: 123n, scale: 2 }),
    });
    assert.notDeepEqual(value, row.value);
    const bytes = encodeRows({
      ...definition, fields: [...definition.fields, ...lineageFields([])],
    }, [{ ...row, value }]);
    const path = join(dir, 'reencoded.avro');
    await writeFile(path, bytes);
    const updated = await base.rewriteFiles({
      removeDataFiles: [original.file.path],
      addDataFiles: [{ path, format: 'AVRO', fileSize: bytes.length,
        recordCount: 1 }],
    });
    const [rewritten] = await Array.fromAsync(updated.scan({ lineage: true }));
    assert.deepEqual(decodeVariant(rewritten.value), decodeVariant(row.value));
    assert.equal(rewritten._row_id, row._row_id);
  },
);

test('file rewrite validation canonicalizes nested types', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-nested-rewrite-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const definition = {
    ...schema,
    fields: [
      ...schema.fields,
      {
        id: 2,
        name: 'profile',
        required: true,
        type: {
          type: 'struct',
          fields: [{ id: 3, name: 'label', required: false, type: 'string' }],
        },
      },
      {
        id: 4,
        name: 'items',
        required: true,
        type: {
          type: 'list',
          'element-id': 5,
          'element-required': true,
          element: {
            type: 'struct',
            fields: [{ id: 6, name: 'count', required: true, type: 'long' }],
          },
        },
      },
      {
        id: 7,
        name: 'attributes',
        required: true,
        type: {
          type: 'map',
          'key-id': 8,
          'value-id': 9,
          'value-required': false,
          key: 'string',
          value: {
            type: 'struct',
            fields: [{
              id: 10, name: 'active', required: true, type: 'boolean',
            }],
          },
        },
      },
    ],
  };
  const empty = await LocalTable.create(dir, definition, { formatVersion: 3 });
  const base = await empty.append([{
    id: 1,
    profile: { label: null },
    items: [{ count: 2n }],
    attributes: new Map([['active', { active: true }], ['absent', null]]),
  }]);
  const [original] = await base.planFiles();
  const [visible] = await Array.fromAsync(base.scan({ lineage: true }));
  const bytes = encodeRows({
    ...definition,
    fields: [...definition.fields, ...lineageFields([])],
  }, [visible]);
  const path = join(dir, 'nested-rewrite.avro');
  await writeFile(path, bytes);

  const rewritten = await base.rewriteFiles({
    removeDataFiles: [original.file.path],
    addDataFiles: [{
      path, format: 'AVRO', fileSize: bytes.length, recordCount: 1,
    }],
  }, {
    signal: new AbortController().signal,
    orc: { keyProvider: () => Buffer.alloc(16) },
  });
  assert.deepEqual(
    await Array.fromAsync(rewritten.scan({ lineage: true })), [visible],
  );
});

test('preserves v2 delete sequences through partition evolution and manifest rewrite',
  async (t) => {
    const { table, dir, data } = await fixture(t, 2);
    const base = await table.append([{ id: 1 }, { id: 4 }]);
    const [{ file: olderFile }] = await base.planFiles();
    const batch = await data('same-commit-data', [1, 2, 3]);
    const equality = await data('equality-delete', [1]);
    const position = pathToFileURL(join(dir, 'position-delete.avro'));
    const bytes = encodeRows(positionSchema, [
      { file_path: batch.path, pos: 1n },
    ]);
    await writeFile(position, bytes);
    const deleted = await base.rowDelta({
      addDataFiles: [batch],
      addDeleteFiles: [
        {
          ...equality,
          content: FileContent.EqualityDeletes,
          equalityIds: [1],
        },
        {
          path: position.href,
          format: 'AVRO',
          fileSize: bytes.byteLength,
          recordCount: 1,
          content: FileContent.PositionDeletes,
          referencedDataFile: batch.path,
        },
      ],
    });
    assert.deepEqual(await rows(deleted), [1, 3, 4]);
    const plannedDeletes = async (table) => new Map(
      (await table.planFiles()).map(({ file, deletes }) => [
        file.path, deletes.map(({ file }) => file.content),
      ]),
    );
    assert.deepEqual(await plannedDeletes(deleted), new Map([
      [olderFile.path, [FileContent.EqualityDeletes]],
      [batch.path, [FileContent.PositionDeletes]],
    ]));

    const evolved = await deleted.updatePartitionSpec([
      { 'source-id': 1, name: 'id_bucket', transform: 'bucket[4]' },
    ]);
    const appended = await evolved.append([{ id: 1 }, { id: 5 }]);
    assert.deepEqual(await rows(appended), [1, 1, 3, 4, 5]);
    assert.equal(new Set((await appended.planFiles()).map(
      ({ specId }) => specId,
    )).size, 2);

    const rewritten = await appended.rewriteManifests({ content: 'all' });
    assert.equal(
      selectSnapshot(rewritten.metadata).summary.operation, 'replace',
    );
    const reopened = await LocalTable.open(dir);
    assert.deepEqual(await plannedDeletes(reopened),
      await plannedDeletes(appended));
    for (const [snapshot, expected] of [
      [base, [1, 4]],
      [deleted, [1, 3, 4]],
      [appended, [1, 1, 3, 4, 5]],
      [rewritten, [1, 1, 3, 4, 5]],
    ]) {
      const records = await Array.fromAsync(
        reopened.scan({ snapshotId: head(snapshot) }),
      );
      assert.deepEqual(records.map(({ id }) => id).sort((a, b) => a - b),
        expected);
    }
  },
);

test('commits imported inserts and position deletes in one v2 snapshot', async (
  t) => {
  const { table: empty, data, dir } = await fixture(t, 2);
  const base = await empty.append([{ id: 1 }, { id: 2 }]);
  const [{ file }] = await base.planFiles();
  const batch = await data('added', [3]);
  const location = pathToFileURL(join(dir, 'deletes.avro'));
  const bytes = encodeRows(positionSchema, [{ file_path: file.path, pos: 0n }]);
  await writeFile(location, bytes);
  const deletion = {
    path: location.href,
    content: FileContent.PositionDeletes,
    format: 'AVRO',
    recordCount: 1,
    fileSize: bytes.byteLength,
    referencedDataFile: file.path,
  };
  const changed = await base.rowDelta(
    { addDataFiles: [batch], addDeleteFiles: [deletion] },
    { validateFromSnapshot: head(base), validateDataFilesExist: [file.path] },
  );
  assert.deepEqual(await rows(changed), [2, 3]);
  assert.deepEqual(await rows(base), [1, 2]);
  assert.equal(changed.metadata.snapshots.length, 2);
  assert.equal(selectSnapshot(changed.metadata).summary['added-records'], '1');
  assert.equal(
    selectSnapshot(changed.metadata).summary['added-position-deletes'],
    '1',
  );
  const stale = await data('stale-replacement', [1, 2]);
  await assert.rejects(
    changed.rewriteFiles(
      { addDataFiles: [stale], removeDataFiles: [file.path] },
      { validateFromSnapshot: head(base) },
    ),
    /New delete file may affect rewritten data/,
  );
  assert.ok((await stat(new URL(stale.path))).isFile());
  const replacement = await data('replacement', [2, 3]);
  const rewritten = await changed.rewriteFiles(
    {
      addDataFiles: [replacement],
      removeDataFiles: [file.path, batch.path],
      removeDeleteFiles: [location.href],
    },
    { dataSequenceNumber: 2n, expectedSnapshotId: head(changed) },
  );
  assert.deepEqual(await rows(rewritten), [2, 3]);
  assert.equal((await rewritten.planFiles())[0].dataSequenceNumber, 2n);
  assert.equal(selectSnapshot(rewritten.metadata).summary.operation, 'replace');
  assert.ok((await stat(location)).isFile());

  const candidate = await data('conflict', [4]);
  await assert.rejects(
    rewritten.rowDelta(
      { addDataFiles: [candidate] },
      {
        validateFromSnapshot: head(base),
        validateNoConflictingDataFiles: true,
      },
    ),
    /Conflicting file since snapshot/,
  );
  assert.ok((await stat(new URL(candidate.path))).isFile());
});

test('rejects a stale v2 rewrite after a position delete', async (t) => {
  const { table, data } = await fixture(t, 2, {
    'commit.retry.min-wait-ms': '0',
  });
  const base = await table.append([{ id: 1 }, { id: 2 }]);
  const [{ file }] = await base.planFiles();
  const stale = {
    addDataFiles: [await data('stale', [1, 2])],
    removeDataFiles: [file.path],
  };
  const deleted = await base.deletePositions([
    { path: file.path, position: 0 },
  ]);
  const conflict = {
    icebergCode: 'COMMIT_CONFLICT', message: /New delete file may affect/,
  };
  await assert.rejects(base.rewriteFiles(stale, { retries: 1 }), conflict);
  await assert.rejects(deleted.rewriteFiles(stale), conflict);
  assert.equal(head(await base.refresh()), head(deleted));

  const rewritten = await deleted.rewriteFiles({
    ...stale,
    addDataFiles: [await data('survivors', [2])],
  }, { validateFromSnapshot: head(deleted) });
  assert.deepEqual(await rows(rewritten), [2]);

  const expired = await rewritten.expireSnapshots({
    olderThan: Number.MAX_SAFE_INTEGER, retainLast: 1,
  });
  const [{ file: survivor }] = await expired.planFiles();
  const replacement = {
    addDataFiles: [await data('repacked', [2])],
    removeDataFiles: [survivor.path],
  };
  await assert.rejects(expired.rewriteFiles(replacement), {
    icebergCode: 'INVALID_OPERATION',
    message: /Cannot determine rewrite history/,
  });
  const repacked = await expired.rewriteFiles(replacement, {
    expectedSnapshotId: head(expired),
  });
  assert.deepEqual(await rows(repacked), [2]);
});

test('allows an equality delete when a rewrite preserves its data sequence',
  async (t) => {
    const { table, data } = await fixture(t, 2, {
      'commit.retry.min-wait-ms': '0',
    });
    const base = await table.append([{ id: 1 }, { id: 2 }]);
    const [{ file, dataSequenceNumber }] = await base.planFiles();
    const deleted = await base.deleteEqual(['id'], [{ id: 1 }]);
    const rewritten = await base.rewriteFiles({
      removeDataFiles: [file.path],
      addDataFiles: [await data('same-sequence', [1, 2])],
    }, {
      retries: 1,
      validateFromSnapshot: head(base),
      dataSequenceNumber,
    });
    assert.equal((await rewritten.planFiles())[0].dataSequenceNumber,
      dataSequenceNumber);
    assert.deepEqual(await rows(rewritten), [2]);
    assert.equal(head(await deleted.refresh()), head(rewritten));

    const other = await fixture(t, 2, {
      'commit.retry.min-wait-ms': '0',
    });
    const otherBase = await other.table.append([{ id: 1 }, { id: 2 }]);
    const [{ file: otherFile }] = await otherBase.planFiles();
    const otherDeleted = await otherBase.deleteEqual(['id'], [{ id: 1 }]);
    await assert.rejects(
      otherBase.rewriteFiles({
        removeDataFiles: [otherFile.path],
        addDataFiles: [await other.data('new-sequence', [1, 2])],
      }, {
        retries: 1,
        validateFromSnapshot: head(otherBase),
      }),
      { icebergCode: 'COMMIT_CONFLICT',
        message: /New delete file may affect rewritten data/ },
    );
    assert.equal(head(await otherBase.refresh()), head(otherDeleted));
  },
);

test('rebase permits equality deletes that still apply after a rewrite', async (t) => {
  const { table, data } = await fixture(t, 2);
  const base = await table.append([{ id: 1 }, { id: 2 }]);
  const [{ file, dataSequenceNumber }] = await base.planFiles();
  const options = { dataSequenceNumber };
  const plan = await prepareFileDelta(
    localFileIO,
    base.metadata,
    {
      removeDataFiles: [file.path],
      addDataFiles: [await data('rebase-same-sequence', [1, 2])],
    },
    options,
    true,
  );
  const concurrent = await base.deleteEqual(['id'], [{ id: 1 }]);
  const rebased = await rebaseRowChange(
    localFileIO,
    base.metadata,
    concurrent.metadata,
    plan,
    options,
  );
  assert.ok(rebased);
});

test('rebase handles empty parents and rejects stale or fixed heads',
  async (t) => {
    const { table, data } = await fixture(t, 2);
    const staged = await data('rebase-empty-parent', [9]);
    const plan = await prepareFileDelta(
      localFileIO,
      table.metadata,
      { addDataFiles: [staged] },
      {},
      false,
    );
    const current = await table.append([{ id: 1 }]);
    const head = selectSnapshot(current.metadata);
    const rebased = await rebaseRowChange(
      localFileIO,
      table.metadata,
      current.metadata,
      plan,
      {},
      { from: undefined, head },
    );
    assert.ok(rebased.prior?.length);

    await assert.rejects(rebaseRowChange(
      localFileIO,
      table.metadata,
      current.metadata,
      plan,
      {},
      { from: head, head: undefined },
    ), { icebergCode: 'COMMIT_CONFLICT' });

    await assert.rejects(rebaseRowChange(
      localFileIO,
      table.metadata,
      current.metadata,
      { ...plan, conflictScope: { fixedHead: true } },
      {},
      { from: undefined, head },
    ), { icebergCode: 'COMMIT_CONFLICT' });

    const lost = { ...head, 'snapshot-id': -1n };
    await assert.rejects(rebaseRowChange(
      localFileIO,
      table.metadata,
      current.metadata,
      plan,
      {},
      { from: lost, head },
    ), { icebergCode: 'COMMIT_CONFLICT' });

    const aborted = new AbortController();
    aborted.abort();
    await assert.rejects(rebaseRowChange(
      localFileIO,
      table.metadata,
      current.metadata,
      plan,
      { signal: aborted.signal },
      { from: undefined, head },
    ), { name: 'AbortError' });
  });

test('rebase compares nullable equality keys and tolerates unreadable bounds',
  async (t) => {
    async function setup(target) {
      const { table } = await fixture(t, 2);
      const nullable = await table.updateSchema({
        ...schema,
        fields: [{ ...schema.fields[0], required: false }],
      });
      const base = await nullable.append([{ id: target }]);
      const pending = await prepareEqualityDelete(
        localFileIO,
        base.metadata,
        base.directory,
        ['id'],
        [{ id: target }],
        {},
      );
      const [file] = pending.groups.flatMap(({ files }) => files);
      return { base, file, pending };
    }

    const matching = await setup(null);
    const matchingCurrent = await matching.base.append([{ id: null }]);
    await assert.rejects(rebaseRowChange(
      localFileIO,
      matching.base.metadata,
      matchingCurrent.metadata,
      matching.pending,
      {},
    ), { icebergCode: 'COMMIT_CONFLICT' });

    const disjoint = await setup(1);
    const disjointCurrent = await disjoint.base.append([{ id: 2 }]);
    await rebaseRowChange(
      localFileIO,
      disjoint.base.metadata,
      disjointCurrent.metadata,
      disjoint.pending,
      {},
    );

    const unreadable = await setup(1);
    const malformed = {
      ...unreadable.file,
      lowerBounds: new Map([[1, new Uint8Array([1])]]),
    };
    const malformedPlan = {
      ...unreadable.pending,
      groups: unreadable.pending.groups.map((group) => ({
        ...group, files: group.files.map(() => malformed),
      })),
    };
    const unreadableCurrent = await unreadable.base.append([{ id: 2 }]);
    await assert.rejects(rebaseRowChange(
      localFileIO,
      unreadable.base.metadata,
      unreadableCurrent.metadata,
      malformedPlan,
      {},
    ), { icebergCode: 'COMMIT_CONFLICT' });
  });

test('v2 rewrites preserve visible rows and their multiplicity', async (t) => {
  const { table, data } = await fixture(t, 2);
  const base = await table.append([1, 2, 2, 3].map((id) => ({ id })));
  const [{ file }] = await base.planFiles();
  const position = await base.deletePositions([
    { path: file.path, position: 0 },
  ]);
  const deleted = await position.deleteEqual(['id'], [{ id: 3 }]);
  const [{ deletes }] = await deleted.planFiles();
  const options = { validateFromSnapshot: head(deleted) };
  const verifyError = /A file rewrite must preserve every visible row/;
  for (const [name, values] of [
    ['restored-position', [1, 2, 2]],
    ['restored-equality', [2, 2, 3]],
    ['missing-duplicate', [2]],
  ]) {
    const replacement = await data(name, values);
    await assert.rejects(deleted.rewriteFiles({
      removeDataFiles: [file.path], addDataFiles: [replacement],
    }, options), verifyError);
    assert.ok((await stat(new URL(replacement.path))).isFile());
  }
  const equality = deletes.find(({ file }) =>
    file.content === FileContent.EqualityDeletes);
  await assert.rejects(deleted.rewriteFiles({
    removeDeleteFiles: [equality.file.path],
  }, options), verifyError);
  assert.equal(head(await deleted.refresh()), head(deleted));
  const rewritten = await deleted.rewriteFiles({
    removeDataFiles: [file.path],
    removeDeleteFiles: deletes.map(({ file }) => file.path),
    addDataFiles: [await data('survivors', [2, 2])],
  }, options);
  assert.deepEqual(await rows(rewritten), [2, 2]);
  assert.equal(selectSnapshot(rewritten.metadata).summary.operation, 'replace');
  assert.deepEqual(await Array.fromAsync(rewritten.scanChanges({
    fromSnapshotExclusive: head(deleted),
  })), []);
});

test('REST v2 rewrites discard artifacts when visible rows change', async (t) => {
  const { table, data, dir } = await fixture(t, 2);
  const base = await table.append([{ id: 1 }, { id: 2 }]);
  const [{ file }] = await base.planFiles();
  const deleted = await base.deleteEqual(['id'], [{ id: 1 }]);
  const id = { namespace: ['test'], name: 'rewrite' };
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return Response.json({});
      }
      assert.equal(request.method, 'GET');
      return new Response(stringifyIcebergJson({
        metadata: deleted.metadata,
        'metadata-location': deleted.metadataLocation,
      }));
    },
  });
  const replacement = await data('stale', [1, 2]);
  const changes = {
    removeDataFiles: [file.path],
    addDataFiles: [replacement],
  };
  const options = { validateFromSnapshot: head(deleted) };
  const metadataFiles = () => readdir(join(dir, 'metadata'));
  const original = await metadataFiles();
  const verifyError = /A file rewrite must preserve every visible row/;
  await assert.rejects(catalog.rewriteFiles(id, changes, options), verifyError);
  await assert.rejects(catalog.transaction(id, async (tx) => {
    await tx.rewriteFiles(changes, options);
  }), verifyError);
  assert.deepEqual((await metadataFiles()).sort(), original.sort());
  assert.ok((await stat(new URL(replacement.path))).isFile());
});

test('v2 mixed rewrites preserve independent data and delete sequences',
  async (t) => {
    const { table, data } = await fixture(t, 2);
    const base = await table.append([{ id: 1 }, { id: 2 }]);
    const deleted = await base.deleteEqual(['id'], [{ id: 1 }]);
    const newer = await deleted.append([{ id: 1 }]);
    const latest = await newer.append([{ id: 3 }]);
    const tasks = await latest.planFiles();
    const original = tasks.find(({ dataSequenceNumber }) =>
      dataSequenceNumber === 4n);
    const [deletion] = tasks.flatMap(({ deletes }) => deletes);
    const replacement = await data('new-data', [3]);
    const updated = await latest.rewriteFiles({
      removeDataFiles: [original.file.path],
      addDataFiles: [replacement],
      removeDeleteFiles: [deletion.file.path],
      addDeleteFiles: [{
        ...await data('new-delete', [1]),
        content: FileContent.EqualityDeletes,
        equalityIds: [1],
      }],
    }, { dataSequenceNumber: 4n });

    const rewritten = await updated.planFiles();
    assert.equal(rewritten.find(({ file }) => file.path === replacement.path)
      .dataSequenceNumber, 4n);
    assert.deepEqual(rewritten.flatMap(({ deletes }) => deletes)
      .map(({ dataSequenceNumber }) => dataSequenceNumber), [2n]);
    assert.deepEqual(await rows(updated), [1, 2, 3]);
  });

test('v2 equality delete conflict checks use equality keys and their metrics',
  async (t) => {
    const { table, data } = await fixture(t, 2);
    const configured = await table.updateSchema({
      ...schema,
      fields: [...schema.fields, {
        id: 2, name: 'category', type: 'string', required: false,
      }],
    });
    const base = await configured.append([
      { id: 1, category: 'A' }, { id: 1, category: 'B' },
      { id: 2, category: 'B' },
    ]);
    const deleted = await base.deleteEqual(['id'], [{ id: 1, category: 'A' }], {
      payloadColumns: ['category'],
    });
    assert.deepEqual(await rows(deleted), [2]);
    const category = { op: 'eq', column: 'category', value: 'B' };
    const delta = { addDataFiles: [await data('candidate', [3])] };
    const options = {
      validateFromSnapshot: head(base), validateNoConflictingDeleteFiles: true,
    };
    await assert.rejects(deleted.rowDelta(delta, {
      ...options, conflictDetectionFilter: category,
    }), /Conflicting file since snapshot/);
    assert.equal(head(await deleted.refresh()), head(deleted));

    const disjoint = await deleted.rowDelta(delta, {
      ...options,
      conflictDetectionFilter: { op: 'and', predicates: [
        category, { op: 'eq', column: 'id', value: 3 },
      ] },
    });
    assert.deepEqual(await rows(disjoint), [2, 3]);
  });

for (const [format, encode] of [
  ['AVRO', encodeRows],
  ['PARQUET', encodeParquet],
  ['ORC', (schema, rows) => encodeOrc(schema, rows).bytes],
]) {
  test(`row delta validates the v2 position delete payload in ${format}`,
    async (t) => {
      const { table, dir } = await fixture(t, 2);
      const base = await table.append([{ id: 1 }, { id: 2 }]);
      const [{ file }] = await base.planFiles();
      const required = positionDeleteSchema(schema.fields);
      const optional = structuredClone(required);
      optional.fields[2].required = false;
      const first = { file_path: file.path, pos: 0n, row: { id: 1 } };
      async function importDelete(name, layout, records) {
        const path = pathToFileURL(join(dir, name));
        const bytes = encode(layout, records);
        await writeFile(path, bytes);
        return base.rowDelta({ addDeleteFiles: [{
          path: path.href,
          format,
          content: FileContent.PositionDeletes,
          recordCount: records.length,
          fileSize: bytes.length,
        }] });
      }
      for (const [name, records] of [
        ['nullable-full', [first]],
        ['nullable-null', [
          first, { file_path: file.path, pos: 1n, row: null },
        ]],
      ]) {
        await assert.rejects(
          importDelete(name, optional, records),
          { icebergCode: 'CORRUPT_DATA', message: /required struct/ },
        );
      }
      assert.equal(head(await LocalTable.open(dir)), head(base));
      const added = await importDelete('required', required, [first]);
      assert.deepEqual(await rows(added), [2]);
      const rewritten = await added.rewritePositionDeleteFiles({
        selection: { rewriteAll: true },
      });
      assert.deepEqual(await rows(rewritten), [2]);
    },
  );
}

test('row delta filters position deletes and ignores compaction', async (t) => {
  const partitionSpec = {
    'spec-id': 0,
    fields: [
      { 'source-id': 1, 'field-id': 1000, name: 'p', transform: 'identity' },
    ],
  };
  const { table, dir, data } = await fixture(t, 2, undefined, partitionSpec);
  const base = await table.append([{ id: 1 }, { id: 2 }]);
  const { file } = (await base.planFiles()).find(
    ({ file }) => file.partition.p === 1,
  );
  const deletes = encodeRows(positionSchema, [
    { file_path: file.path, pos: 0n },
  ]);
  async function positionDelete(name) {
    const path = pathToFileURL(join(dir, name + '.avro'));
    await writeFile(path, deletes);
    return {
      path: path.href,
      format: 'AVRO',
      content: FileContent.PositionDeletes,
      recordCount: 1,
      fileSize: deletes.byteLength,
      referencedDataFile: file.path,
      partition: file.partition,
    };
  }
  const original = await positionDelete('original');
  const deleted = await base.rowDelta({ addDeleteFiles: [original] });
  const compacted = await deleted.rewriteFiles({
    addDeleteFiles: [await positionDelete('compacted')],
    removeDeleteFiles: [original.path],
  });
  const insert = { ...(await data('insert', [2])), partition: { p: 2 } };
  await assert.rejects(
    compacted.rowDelta({ addDataFiles: [insert] }, {
      validateFromSnapshot: head(base),
      validateNoConflictingDeleteFiles: true,
      conflictDetectionFilter: { op: 'eq', column: 'id', value: 1 },
    }),
    /Conflicting file since snapshot/,
  );
  const disjoint = await compacted.rowDelta({ addDataFiles: [insert] }, {
    validateFromSnapshot: head(base),
    validateNoConflictingDeleteFiles: true,
    conflictDetectionFilter: { op: 'eq', column: 'id', value: 2 },
  });
  assert.deepEqual(await rows(disjoint), [2, 2]);
  const next = { ...(await data('next', [2])), partition: { p: 2 } };
  const afterCompaction = await disjoint.rowDelta({ addDataFiles: [next] }, {
    validateFromSnapshot: head(deleted),
    validateNoConflictingDeleteFiles: true,
  });
  assert.deepEqual(await rows(afterCompaction), [2, 2, 2]);
});

test(
  'rejects missing equality keys and preserves sequence when rewriting equality deletes',
  async (t) => {
    const { table: empty, dir } = await fixture(t, 2);
    const base = await empty.append([{ id: 1 }]);
    async function deleteFile(name, fileSchema) {
      const path = pathToFileURL(join(dir, name + '.avro'));
      const bytes = encodeRows(fileSchema, [{ id: 1 }]);
      await writeFile(path, bytes);
      return {
        path: path.href,
        format: 'AVRO',
        content: FileContent.EqualityDeletes,
        equalityIds: [1],
        recordCount: 1,
        fileSize: bytes.byteLength,
      };
    }
    const invalid = await deleteFile('invalid', {
      ...schema,
      fields: [{ ...schema.fields[0], id: 2 }],
    });
    await assert.rejects(
      base.rowDelta({ addDeleteFiles: [invalid] }),
      /Missing equality field ID 1/,
    );
    const original = await deleteFile('original', schema);
    const deleted = await base.rowDelta({ addDeleteFiles: [original] });
    assert.deepEqual(await rows(deleted), []);
    const latest = await deleted.append([{ id: 1 }]);
    const replacement = await deleteFile('replacement', schema);
    const rewritten = await latest.rewriteFiles({
      addDeleteFiles: [{ ...replacement, dataSequenceNumber: 2n }],
      removeDeleteFiles: [original.path],
    });
    assert.deepEqual(await rows(rewritten), [1]);
  },
);

test('v3 imports require inherited Puffin deletion vector IDs', async (t) => {
  const { table, dir } = await fixture(t, 3);
  const base = await table.append([{ id: 1 }, { id: 2 }]);
  const [{ file }] = await base.planFiles();
  const { bytes, blobs: [blob] } = writeDeletionVectorPuffin([
    { path: file.path, positions: [0n] },
  ]);
  async function importVector(name, payload) {
    const path = pathToFileURL(join(dir, name + '.puffin'));
    await writeFile(path, payload);
    return base.rowDelta({ addDeleteFiles: [{
      path: path.href,
      format: 'PUFFIN',
      content: FileContent.PositionDeletes,
      fileSize: payload.byteLength,
      recordCount: blob.cardinality,
      contentOffset: blob.offset,
      contentSize: blob.length,
      referencedDataFile: file.path,
    }] });
  }
  for (const key of ['snapshot-id', 'sequence-number']) {
    const payload = Buffer.from(bytes);
    const token = `"${key}":-1`;
    const offset = payload.indexOf(token);
    assert.ok(offset >= 0);
    payload.write('12', offset + token.length - 2);
    await assert.rejects(importVector(key, payload), {
      icebergCode: 'CORRUPT_DATA',
      message: /snapshot ID and sequence number must be -1/,
    });
    assert.equal(head(await base.refresh()), head(base));
  }
  assert.deepEqual(await rows(await importVector('valid', bytes)), [2]);
});

for (const [formatVersion, layout] of [
  [3],
  [4, 'draft'],
  [4, 'java-1.12-preview'],
]) {
  test(`imports v${formatVersion}${layout ? ` ${layout}` : ''
    } deletion vectors for new and retained files`, async (t) => {
    const {
      table: empty,
      data,
      dir,
    } = await fixture(
      t,
      formatVersion,
      layout && { 'write.v4.manifest-layout': layout },
    );
    const added = await data('data', [1, 2, 3]);
    async function vector(name, positions, target = added.path) {
      const path = pathToFileURL(join(dir, name + '.puffin'));
      const {
        bytes,
        blobs: [{ offset, length, cardinality }],
      } = writeDeletionVectorPuffin([{ path: target, positions }]);
      await writeFile(path, bytes);
      return {
        path: path.href,
        format: 'PUFFIN',
        content: FileContent.PositionDeletes,
        fileSize: bytes.byteLength,
        recordCount: cardinality,
        contentOffset: offset,
        contentSize: length,
        referencedDataFile: added.path,
      };
    }

    const original = await vector('first', [0]);
    const before = await empty.rowDelta({
      addDataFiles: [added],
      addDeleteFiles: [original],
    });
    assert.deepEqual(await rows(before), [2, 3]);
    if (layout === 'draft') {
      const root = await decodeV4Manifest(
        await localFileIO.read(
          selectSnapshot(before.metadata)['root-manifest'],
        ),
      );
      const [manifest] = root.files;
      const leaf = await decodeV4Manifest(
        await localFileIO.read(
          new URL(manifest.location, before.metadata.location + '/').href,
        ),
      );
      assert.equal(leaf.files[0].location, added.path);
    }
    const wrongTarget = await data('other', [1]);
    const mismatched = await vector('wrong-target', [0, 1], wrongTarget.path);
    await assert.rejects(
      before.rowDelta({ addDeleteFiles: [mismatched] }),
      /references a different data file/,
    );
    const incomplete = await vector('incomplete', [1]);
    await assert.rejects(
      before.rowDelta({ addDeleteFiles: [incomplete] }),
      /must preserve deleted rows/,
    );
    const target = layout === 'draft' ? 'data.avro' : added.path;
    const replacement = await vector('replacement', [0, 1], target);
    const delta = { addDeleteFiles: [replacement] };
    if (layout === 'draft') {
      delta.removeDeleteFiles = [original.path];
      await assert.rejects(
        before.rowDelta({ removeDeleteFiles: delta.removeDeleteFiles }),
        /must supply its replacement/,
      );
      replacement.referencedDataFile = fileURLToPath(added.path);
    }
    const constrained = layout === 'draft'
      ? await before.updateConstraints([{
        action: 'add',
        constraint: {
          type: 'check', name: 'no_three', enforced: true,
          expression: {
            type: 'lt', left: { type: 'reference', id: 1 }, right: 3,
          },
        },
      }])
      : before;
    const replaced = await constrained.rowDelta(delta);
    assert.deepEqual(await rows(replaced), [3]);
    assert.deepEqual(await rows(before), [2, 3]);
    assert.equal((await replaced.planFiles())[0].deletes.length, 1);
    const concurrent = await vector('concurrent', [0, 1, 2], target);
    await assert.rejects(
      replaced.rowDelta(
        { addDeleteFiles: [concurrent] },
        { validateFromSnapshot: head(before) },
      ),
      /Concurrent deletion vector/,
    );
    if (layout === 'draft') {
      const root = await decodeV4Manifest(
        await localFileIO.read(
          selectSnapshot(replaced.metadata)['root-manifest'],
        ),
      );
      assert.equal(
        root.files.find(
          (file) => file.contentType === 0 && file.tracking.status === 4,
        ).location,
        target,
      );
    }
  });
}

test(
  'retires V2 position deletes and removes only the affected V3 vectors',
  async (t) => {
    const { table, data, dir } = await fixture(t, 2);
    const first = await data('a', [1, 2, 3]);
    const second = await data('b', [4, 5]);
    const base = await table.rowDelta({ addDataFiles: [first, second] });
    const shared = await base.deletePositions([
      { path: first.path, position: 0n },
      { path: second.path, position: 0n },
    ]);
    const legacy = await shared.deletePositions([
      { path: first.path, position: 1n },
    ]);
    const upgraded = await legacy.upgrade(3);
    const path = pathToFileURL(join(dir, 'shared.puffin'));
    const targets = [
      { path: first.path, positions: [0n, 1n] },
      { path: second.path, positions: [0n] },
    ];
    const { bytes, blobs } = writeDeletionVectorPuffin(targets);
    await writeFile(path, bytes);
    const vectors = blobs.map(({ offset, length, cardinality }, i) => ({
      path: path.href,
      format: 'PUFFIN',
      content: FileContent.PositionDeletes,
      fileSize: bytes.length,
      recordCount: cardinality,
      contentOffset: offset,
      contentSize: length,
      referencedDataFile: targets[i].path,
    }));
    const deletes = (source) =>
      Array.fromAsync(source.scanMetadata('delete_files'));
    assert.equal((await deletes(upgraded)).length, 2);

    const partial = await upgraded.rowDelta({ addDeleteFiles: [vectors[0]] });
    assert.deepEqual((await deletes(partial)).map((file) => file.file_format)
      .sort(), ['PARQUET', 'PUFFIN']);
    const summary = selectSnapshot(partial.metadata).summary;
    assert.equal(summary['added-dvs'], '1');
    assert.equal(summary['added-position-delete-files'], '0');
    assert.equal(summary['added-position-deletes'], '2');
    assert.equal(summary['removed-position-delete-files'], '1');

    const migrated = await partial.rowDelta({ addDeleteFiles: [vectors[1]] });
    assert.deepEqual((await deletes(migrated)).map((file) => file.file_format),
      ['PUFFIN', 'PUFFIN']);
    assert.deepEqual(await rows(migrated), [3, 5]);

    const removed = await migrated.rowDelta({ removeDataFiles: [first.path] });
    const remaining = await deletes(removed);
    assert.equal(remaining.length, 1);
    const [surviving] = remaining;
    assert.equal(surviving.content_offset, vectors[1].contentOffset);
    assert.equal(selectSnapshot(removed.metadata).summary['removed-dvs'], '1');
    assert.deepEqual(await rows(removed), [5]);

    const rewritten = await removed.removeFiles([second.path]);
    assert.deepEqual(await deletes(rewritten), []);
    assert.deepEqual(await rows(rewritten), []);
    assert.deepEqual(await rows(partial), [3, 5]);
    assert.deepEqual(await rows(migrated), [3, 5]);
    assert.deepEqual(await rows(removed), [5]);
  },
);

test(
  'validates lineage and enforced rules on prewritten draft v4 replacements',
  async (t) => {
    const { table: empty, data, dir } = await fixture(t, 4);
    const check = {
      type: 'check',
      name: 'positive',
      enforced: true,
      expression: { type: 'gt', left: { type: 'reference', id: 1 }, right: 0 },
    };
    const configured = await empty.updateConstraints([
      { action: 'add', constraint: check },
    ]);
    const base = await configured.append([{ id: 7 }]);
    const [original] = await base.planFiles();
    const [row] = await Array.fromAsync(base.scan({ lineage: true }));
    const without = await data('without-lineage', [7]);
    await assert.rejects(
      base.rewriteFiles({
        addDataFiles: [without],
        removeDataFiles: [original.file.path],
      }),
      /must preserve assigned row lineage/,
    );

    async function prewritten(name, value) {
      const path = pathToFileURL(join(dir, name + '.avro'));
      const bytes = encodeRows(
        { ...schema, fields: [...schema.fields, ...lineageFields([], 4)] },
        [{ ...row, id: value }],
      );
      await writeFile(path, bytes);
      return {
        path: path.href,
        format: 'AVRO',
        fileSize: bytes.byteLength,
        recordCount: 1,
      };
    }
    const invalid = await prewritten('invalid', -1);
    await assert.rejects(
      base.rewriteFiles({
        addDataFiles: [invalid],
        removeDataFiles: [original.file.path],
      }, { trustRewrittenRows: true }),
      /Constraint positive would be violated/,
    );
    const replaced = await base.rewriteFiles({
      addDataFiles: [await prewritten('valid', 7)],
      removeDataFiles: [original.file.path],
    });
    assert.deepEqual(await Array.fromAsync(replaced.scan({ lineage: true })), [
      row,
    ]);
  },
);
