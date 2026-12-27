import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

const { values } = parseArgs({ options: {
  build: { type: 'string', default: 'dist' },
  operation: { type: 'string', default: 'update' },
  version: { type: 'string', default: '4' },
  rows: { type: 'string' },
} });
const { operation } = values;
const update = operation === 'update';
const merge = operation === 'merge';
const positions = operation === 'positions' || merge;
const version = Number(values.version);
const rows = Number(values.rows ?? (update ? 30_000 : 220_000));
const half = Math.floor(rows / 2);
const operations = ['update', 'delete', 'partial', 'positions', 'merge'];
if (!operations.includes(operation) ||
    (merge && version < 3) ||
    ![2, 3, 4].includes(version) || (update && version !== 4) ||
    !Number.isSafeInteger(rows) || rows < 2) {
  throw new RangeError(
    'Choose update (v4), merge (v3–v4), delete, partial or positions ' +
      '(v2–v4) with at least two rows',
  );
}
const build = pathToFileURL(resolve(values.build) + '/');
const { LocalTable } = await import(new URL('entrypoints/table.js', build));

async function prepare(root) {
  const fields = ['id', 'n'].map((name, i) =>
    ({ id: i + 1, name, type: 'int', required: true }));
  if (update) {
    for (let i = 0; i < 20; i++) {
      fields.push({
        id: i + 3, name: 'attr' + i, type: 'string', required: true,
      });
    }
  }
  const schema = { type: 'struct', 'schema-id': 0, fields };
  const table = await LocalTable.create(root, schema, {
    formatVersion: version,
    properties: {
      'write.delete.mode': 'merge-on-read',
      'write.parquet.compression-codec': 'uncompressed',
    },
  });
  function* input() {
    for (let id = 0; id < rows; id++) {
      const row = { id, n: id };
      if (update) {
        for (let i = 0; i < 20; i++) {
          row['attr' + i] = `${id}-field-${i}-keep-this-payload`;
        }
      }
      yield row;
    }
  }
  const base = await table.append(input(), { maxRowsPerFile: rows });
  const tasks = await base.planFiles();
  assert.equal(tasks.length, 1);
  if (merge) {
    await base.deletePositions(evenPositions(tasks[0].file.path));
  }
}

function* evenPositions(path) {
  for (let position = 0; position < rows; position += 2) {
    yield { path, position };
  }
}

async function measure(root) {
  const table = await LocalTable.open(root);
  assert.equal(await table.countRows(), BigInt(merge ? half : rows));
  const remaining = operation === 'partial' || positions
    ? half - Number(merge) : 0;
  const [target] = positions ? await table.planFiles() : [];
  globalThis.gc?.();
  const cpu = process.cpuUsage();
  const start = performance.now();
  let result;
  if (update) {
    await table.updateWhere(
      { op: 'lt', column: 'id', value: half }, { n: -1 }, { columnFiles: true },
    );
  } else if (merge) {
    const { path } = target.file;
    await table.deletePositions([{ path, position: 0 }, { path, position: 1 }]);
  } else if (positions) {
    await table.deletePositions(evenPositions(target.file.path));
  } else {
    result = await table.deleteWhereWithCount({
      op: 'gte', column: 'id', value: remaining,
    });
  }
  const elapsedMs = performance.now() - start;
  const used = process.cpuUsage(cpu);
  const peakRssKiB = process.resourceUsage().maxRSS;
  const reopened = await LocalTable.open(root);
  if (!update && !positions) {
    assert.equal(result.rowsAffected, BigInt(rows - remaining));
  }
  const firstOdd = merge ? 3 : 1;
  let count = 0;
  for await (const row of reopened.scan()) {
    assert.equal(row.id, positions ? 2 * count + firstOdd : count);
    count++;
    assert.equal(row.n, update && row.id < half ? -1 : row.id);
    if (update) {
      assert.equal(row.attr19, `${row.id}-field-19-keep-this-payload`);
    }
  }
  assert.equal(count, update ? rows : remaining);
  console.log(JSON.stringify({
    operation, version, rows, elapsedMs, peakRssKiB,
    cpuMs: (used.user + used.system) / 1000,
  }));
}

// Isolate fixture creation so it contributes neither time nor peak RSS.
if (process.send) {
  const [root] = await once(process, 'message');
  await prepare(root);
} else {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-row-change-'));
  try {
    const child = fork(import.meta.filename, process.argv.slice(2));
    child.send(root);
    const [code] = await once(child, 'exit');
    assert.equal(code, 0, 'Fixture generation failed');
    await measure(root);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}
