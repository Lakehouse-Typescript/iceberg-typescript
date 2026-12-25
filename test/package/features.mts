import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { scanArrow, scanArrowIPC } from 'iceberg-typescript/arrow';
import type { ArrowBatch } from 'iceberg-typescript/arrow';
import { createS3FileIO } from 'iceberg-typescript/s3';
import { LocalTable } from 'iceberg-typescript/table';
import {
  RecordBatch,
  Table as ArrowTable,
  tableFromIPC,
  tableToIPC,
} from 'arrow-typescript';

const io = createS3FileIO();
io.destroy();
const directory = await mkdtemp(join(tmpdir(), 'iceberg-arrow-consumer-'));
try {
  const id = 9_007_199_254_740_993n;
  const empty = await LocalTable.create(directory, {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'long', required: true }],
  });
  const table = await empty.append([{ id }]);
  const arrow: unknown[] = [];
  for await (const batch of scanArrow(table)) {
    const record: ArrowBatch = batch;
    assert.ok(record instanceof RecordBatch);
    assert.equal(record.constructor, RecordBatch);
    assert.equal(record.schema.fields[0]?.type, 'int64');
    const ipc = tableToIPC(new ArrowTable(record.schema, [record]));
    const ids = tableFromIPC(ipc).getChild('id');
    assert.ok(ids);
    assert.deepEqual([...ids], [id]);
    arrow.push(record.get(0)?.id);
  }
  assert.deepEqual(arrow, [id]);
  const chunks: Uint8Array[] = [];
  for await (const chunk of scanArrowIPC(table)) {
    chunks.push(chunk);
  }
  const stream = Buffer.concat(chunks);
  const ipcIds = tableFromIPC(stream).getChild('id');
  assert.ok(ipcIds);
  assert.deepEqual([...ipcIds], [id]);
  const cli = new URL(
    './node_modules/iceberg-typescript/dist/cli.js', import.meta.url,
  );
  const output = execFileSync('node', [
    fileURLToPath(cli), 'arrow', directory,
  ]);
  assert.deepEqual([...tableFromIPC(output).getChild('id') ?? []], [id]);
} finally {
  await rm(directory, { recursive: true, force: true });
}
