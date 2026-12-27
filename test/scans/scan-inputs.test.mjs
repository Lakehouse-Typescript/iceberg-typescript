import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  aggregateRows, countRows, scanAppends, scanChanges, scanColumns,
  scanRowBatches, scanRows,
} from 'iceberg-typescript/scan';
import { localFileIO } from 'iceberg-typescript/storage';
import { LocalTable } from 'iceberg-typescript/table';

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-scan-inputs-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const table = await LocalTable.create(root, {
    type: 'struct', 'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'score', type: 'int', required: true },
    ],
  });
  return table.append([
    { id: 1, score: 42 }, { id: 2, score: 17 }, { id: 3, score: 17 },
  ], { format: 'avro' });
}

test('deferred readers retain the original filter and projection', async (t) => {
  const table = await fixture(t);
  const source = [localFileIO, table.metadata];
  const values = [42];
  const path = ['id'];
  const options = {
    where: { op: 'in', column: 'score', values }, columns: [path],
  };
  const rows = [
    table.scan(options), scanRows(...source, options),
    table.scanAppends(options), scanAppends(...source, options),
  ];
  const batches = [
    table.scanRowBatches(options), scanRowBatches(...source, options),
  ];
  const columns = [
    table.scanColumns(options), scanColumns(...source, options),
  ];
  const changes = [
    table.scanChanges(options), scanChanges(...source, options),
  ];
  values[0] = 17;
  path[0] = 'score';
  for (const stream of rows) {
    assert.deepEqual(await Array.fromAsync(stream), [{ id: 1 }]);
  }
  for (const stream of batches) {
    assert.deepEqual(await Array.fromAsync(stream), [[{ id: 1 }]]);
  }
  for (const stream of columns) {
    assert.deepEqual(await Array.fromAsync(stream), [
      { rowCount: 1, columns: { id: [1] } },
    ]);
  }
  for (const stream of changes) {
    const events = await Array.fromAsync(stream);
    assert.deepEqual(events.map(({ type, row }) => [type, row]), [
      ['INSERT', { id: 1 }],
    ]);
  }
});

test('counts and aggregates capture input before the first await', async (t) => {
  const table = await fixture(t);
  const options = { where: { op: 'eq', column: 'score', value: 42 } };
  const path = ['id'];
  const requests = [{ op: 'min', column: path }, { op: 'count' }];
  const pending = Promise.all([
    table.countRows(options), countRows(localFileIO, table.metadata, options),
    table.aggregate(requests, options),
    aggregateRows(localFileIO, table.metadata, requests, options),
  ]);
  options.where.value = 17;
  path[0] = 'score';
  requests.length = 0;
  assert.deepEqual(await pending, [1n, 1n, [1, 1n], [1, 1n]]);
});
