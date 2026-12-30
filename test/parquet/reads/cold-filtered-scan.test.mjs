import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { evalArgs } from '../../runtime/helpers.mjs';
import { LocalTable } from '../../../dist/entrypoints/table.js';

const count = 50_000;
const tableModule = new URL(
  '../../../dist/entrypoints/table.js', import.meta.url,
)
  .href;
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 's', type: 'string', required: true },
    { id: 3, name: 'flag', type: 'boolean', required: true },
    { id: 4, name: 'score', type: 'double', required: true },
    { id: 5, name: 'wide', type: 'long', required: true },
  ],
};

async function seed(t, properties = {}) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-cold-scan-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const table = await LocalTable.create(root, schema, { properties });
  await table.append(
    Array.from({ length: count }, (_, id) => ({
      id,
      s: `k${id % 10}`,
      flag: id % 2 === 0,
      score: (id % 19) + 0.25,
      wide: BigInt(id % 13),
    })),
  );
  return root;
}

function runCold(root, operation) {
  const child = `
    import assert from 'node:assert/strict';
    import { LocalTable } from ${JSON.stringify(tableModule)};
    const [root, operation] = process.argv.slice(-2);
    const table = await LocalTable.open(root);
    const cases = {
      string: ['s', 'k3', (id) => id % 10 === 3],
      boolean: ['flag', true, (id) => id % 2 === 0],
      double: ['score', 3.25, (id) => id % 19 === 3],
      long: ['wide', 3n, (id) => id % 13 === 3],
    };
    if (cases[operation]) {
      const [column, value, matches] = cases[operation];
      for (let pass = 0; pass < 2; pass++) {
        const seen = new Uint8Array(${count});
        const where = { op: 'eq', column, value };
        for await (const row of table.scan({ where })) {
          assert.ok(matches(row.id), 'unexpected row ' + row.id);
          assert.equal(row.id >= 0 && row.id < ${count}, true);
          assert.equal(seen[row.id]++, 0, 'duplicate row ' + row.id);
        }
        for (let id = 0; id < ${count}; id++) {
          assert.equal(seen[id], Number(matches(id)), 'row ' + id);
        }
      }
    } else if (operation === 'delete') {
      await table.deleteWhere({ op: 'eq', column: 'flag', value: true });
    } else if (operation === 'update') {
      await table.updateWhere(
        { op: 'eq', column: 's', value: 'k3' }, { score: -1 },
      );
    } else if (operation === 'merge') {
      const source = Array.from({ length: 500 }, (_, index) => ({
        id: index * 100 + 3,
      }));
      await table.mergeInto(source, {
        keys: ['id'], whenNotMatched: null,
        whenMatched: () => ({ action: 'update', values: { score: -1 } }),
      });
    }
    console.log('done');
  `;
  const result = spawnSync(
    process.execPath,
    evalArgs(child, root, operation),
    { encoding: 'utf8', timeout: 90_000 },
  );
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout.trim(), 'done', result.stderr);
}

test('the first filtered Parquet scan returns exactly the matching rows', async (t) => {
  const root = await seed(t);
  for (const type of ['string', 'boolean', 'double', 'long']) {
    runCold(root, type);
  }
});

for (const operation of ['delete', 'update', 'merge']) {
  test(`a cold Parquet ${operation} preserves rows`, async (t) => {
    const root = await seed(t, {
      'write.delete.mode': 'merge-on-read',
      'write.update.mode': 'copy-on-write',
    });
    runCold(root, operation);
    const table = await LocalTable.open(root);
    const seen = new Uint8Array(count);
    for await (const row of table.scan()) {
      assert.equal(seen[row.id]++, 0);
      if (operation === 'delete') {
        assert.equal(row.id % 2, 1);
      }
      if (operation === 'update') {
        assert.equal(row.score, row.id % 10 === 3 ? -1 : (row.id % 19) + 0.25);
      }
      if (operation === 'merge') {
        assert.equal(row.score, row.id % 100 === 3 ? -1 : (row.id % 19) + 0.25);
      }
    }
    for (let id = 0; id < count; id++) {
      assert.equal(
        seen[id],
        Number(operation !== 'delete' || id % 2 !== 0),
        `row ${id}`,
      );
    }
  });
}
