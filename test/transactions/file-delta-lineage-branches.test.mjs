import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { localFileIO } from '../../dist/io/local/file-io.js';
import { lineageFields } from '../../dist/metadata/index.js';
import { ManifestContent } from '../../dist/manifests/wire.js';
import {
  validateRewriteRows,
  validateRewrittenLineage,
}
  from '../../dist/write/file-delta/lineage.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

test('rewrite lineage validation rejects malformed files', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-lineage-validation-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let table = await LocalTable.create(dir, schema, {
    formatVersion: 3,
    properties: { 'write.format.default': 'avro' },
  });
  table = await table.append([{ id: 1 }, { id: 2 }], { format: 'avro' });
  const [task] = await table.planFiles();
  const liveFile = (file) => ({
    file,
    specId: 0,
    sequence: 0n,
    snapshotId: table.metadata['current-snapshot-id'],
  });
  const [first, second] = await Array.fromAsync(
    table.scan({ lineage: true }),
  );
  const avroSchema = {
    ...schema,
    fields: [...schema.fields, ...lineageFields([])],
  };
  async function dataFile(name, rows, recordCount = BigInt(rows.length)) {
    const bytes = encodeRows(avroSchema, rows);
    const path = pathToFileURL(join(dir, name + '.avro')).href;
    await writeFile(new URL(path), bytes);
    return {
      ...task.file,
      path,
      format: 'AVRO',
      fileSize: BigInt(bytes.length),
      recordCount,
    };
  }

  const duplicate = await dataFile('duplicate', [
    first,
    {
      ...second,
      _row_id: first._row_id,
      _last_updated_sequence_number: first._last_updated_sequence_number,
    },
  ]);
  await assert.rejects(
    validateRewrittenLineage(
      localFileIO,
      table.metadata,
      [liveFile(duplicate)],
      [],
      {},
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );

  const shortInput = await dataFile(
    'short-input', [first], task.file.recordCount,
  );
  await assert.rejects(
    validateRewrittenLineage(
      localFileIO, table.metadata, [liveFile(shortInput)], [], {},
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );

  const original = await dataFile('original', [first, second]);
  const wrongId = await dataFile('wrong-id', [
    first,
    { ...second, _row_id: second._row_id + 100n },
  ]);
  await assert.rejects(
    validateRewrittenLineage(
      localFileIO, table.metadata, [liveFile(original)], [wrongId], {},
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const longOutput = await dataFile(
    'long-output', [first, second], BigInt(task.file.recordCount) + 1n,
  );
  await assert.rejects(
    validateRewrittenLineage(
      localFileIO, table.metadata, [liveFile(original)], [longOutput], {},
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );
});

test('rewrite lineage validation assigns untracked legacy rows', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-unassigned-lineage-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let table = await LocalTable.create(join(dir, 'legacy'), schema, {
    formatVersion: 1,
  });
  table = await table.append([{ id: 1 }], { format: 'avro' });
  const [task] = await table.planFiles();

  await validateRewrittenLineage(
    localFileIO,
    table.metadata,
    [{
      file: task.file,
      specId: 0,
      sequence: 0n,
      snapshotId: table.metadata['current-snapshot-id'],
    }],
    [task.file],
    {},
  );
});

test('rewrite row comparison masks newly assigned row IDs', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-row-id-rewrite-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
  table = await table.append([{ id: 1 }]);
  const metadata = table.metadata;
  const snapshot = metadata.snapshots.find(
    (entry) => entry['snapshot-id'] === metadata['current-snapshot-id'],
  );
  const [task] = await table.planFiles();
  const candidateSnapshot = { ...snapshot, 'first-row-id': 0n };
  await assert.rejects(
    validateRewriteRows(
      localFileIO,
      metadata,
      metadata,
      undefined,
      candidateSnapshot,
      {
        verifyRewriteRows: 'changed-files',
        removed: [],
        groups: [{ content: ManifestContent.Data, files: [task.file] }],
      },
      undefined,
      undefined,
      undefined,
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});
