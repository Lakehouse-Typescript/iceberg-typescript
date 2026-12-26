import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

const { values } = parseArgs({ options: {
  build: { type: 'string', default: 'dist' },
  rows: { type: 'string', default: '50000' },
  runs: { type: 'string', default: '5' },
} });
const rows = Number(values.rows);
const runs = Number(values.runs);
if (![rows, runs].every((n) => Number.isSafeInteger(n) && n > 0)) {
  throw new RangeError('Expected positive integers for --rows and --runs');
}
const { LocalTable } = await import(pathToFileURL(
  resolve(values.build, 'entrypoints/table.js'),
));
const sortOrder = { 'order-id': 1, fields: [{
  'source-id': 1, transform: 'identity', direction: 'asc',
  'null-order': 'nulls-last',
}] };

// Each representation has the same signed ordering, including Java UUIDs.
const keys = Array.from({ length: rows }, (_, i) => Math.imul(i, 0x9e3779b1));
const expected = keys.toSorted((a, b) => a - b);
for (const type of ['int', 'decimal(20,2)', 'uuid']) {
  const schema = { type: 'struct', 'schema-id': 0, fields: [
    { id: 1, name: 'key', type, required: true },
    { id: 2, name: 'id', type: 'int', required: true },
  ] };
  const input = keys.map((id) => {
    if (type === 'uuid') {
      const hex = (id >>> 0).toString(16).padStart(8, '0');
      return { key: hex + '-c7bd-11ee-99b4-0242ac120002', id };
    }
    return { key: type === 'int' ? id : id + '.01', id };
  });
  const samples = [];
  for (let run = -1; run < runs; run++) {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-sorted-'));
    try {
      const table = await LocalTable.create(root, schema, {
        formatVersion: 2, sortOrder, durability: 'buffered',
      });
      const start = performance.now();
      const result = await table.append(input, { maxRowsPerFile: rows });
      const elapsed = performance.now() - start;
      const tasks = await result.planFiles();
      assert.equal(tasks.length, 1, 'Reduce --rows to fit one sorted file');
      assert.equal(tasks[0].file.sortOrderId, 1);
      const ids = await Array.fromAsync(
        result.scan({ columns: ['id'] }), (row) => row.id,
      );
      assert.deepEqual(ids, expected);
      if (run >= 0) {samples.push(elapsed);}
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }
  const medianMs = samples.toSorted((a, b) => a - b)[Math.floor(runs / 2)];
  console.log(JSON.stringify({ type, rows, medianMs, samples }));
}
