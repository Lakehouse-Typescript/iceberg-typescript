// Run with Node 22 and the release tarball path before publishing.
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const workspace = mkdtempSync(join(tmpdir(), 'packed-filters-'));
try {
  const archive = resolve(process.argv[2]);
  execFileSync('npm', [
    'install', '--ignore-scripts', '--no-audit', '--no-fund', archive,
  ], { cwd: workspace, stdio: 'inherit' });
  // Each first filtered scan needs a fresh optimizer state.
  for (let seed = 1; seed <= 20; seed++) {
    execFileSync(process.execPath, [
      '--input-type=module', '-e', `await (${check})(${seed})`,
    ], { cwd: workspace, stdio: 'inherit' });
  }
} finally {
  rmSync(workspace, { recursive: true, force: true });
}

async function check(seed) {
  const { default: assert } = await import('node:assert/strict');
  const { defineSchema, required, Expressions } = await import(
    'iceberg-typescript'
  );
  const { LocalTable } = await import('iceberg-typescript/table');
  let state = seed * 7919 + 1;
  const random = () => {
    state = (state * 1103515245 + 12345) & 0x7fffffff;
    return state / 0x7fffffff;
  };
  const cut = random() * 100;
  const length = 30000 + Math.floor(random() * 40000);
  const rows = Array.from({ length }, (_, id) => ({ id, v: random() * 100 }));
  const schema = defineSchema([required('id', 'int'), required('v', 'double')]);
  const empty = await LocalTable.create('table-' + seed, schema);
  const table = await empty.append(rows);
  const where = Expressions.greaterThan('v', cut);
  const remaining = new Set(rows.map(({ id }) => id));
  for await (const row of table.scan({ where })) {
    assert.ok(row.v > cut && remaining.delete(row.id), 'scan seed ' + seed);
  }
  assert.equal(remaining.size, rows.filter(({ v }) => v <= cut).length);
  const updated = await table.deleteWhere(where);
  for await (const row of updated.scan()) {
    assert.ok(remaining.delete(row.id), 'delete seed ' + seed);
  }
  assert.equal(remaining.size, 0, 'delete seed ' + seed);
}
