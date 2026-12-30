import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { availableParallelism } from 'node:os';
import { test } from 'node:test';
import { evalArgs } from '../../runtime/helpers.mjs';

test('keeps the process alive until write workers are ready', {
  skip: availableParallelism() < 2,
}, () => {
  const pool = new URL(
    '../../../dist/parquet/write/column/pool.js', import.meta.url,
  );
  const script =
    'import(' + JSON.stringify(pool.href) + ').then(async (pool) => {' +
    'if (await pool.waitForIdleParquetWriteWorkers(2)) ' +
    "process.stdout.write('ready');" +
    '}).catch((error) => { console.error(error); process.exitCode = 1; });';
  // Node workers inherit --input-type, which is invalid for a worker file.
  const args = process.versions.deno ? evalArgs(script) : ['--eval', script];
  const child = spawnSync(process.execPath, args, {
    encoding: 'utf8', timeout: 15_000,
  });
  assert.ifError(child.error);
  assert.equal(child.status, 0, child.stderr);
  assert.equal(child.stdout, 'ready');
});
