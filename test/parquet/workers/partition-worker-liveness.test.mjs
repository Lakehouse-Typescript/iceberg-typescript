import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { availableParallelism, tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { evalArgs } from '../../runtime/helpers.mjs';
import { LocalTable } from '../../../dist/entrypoints/table.js';

const tableModule = new URL(
  '../../../dist/entrypoints/table.js', import.meta.url,
)
  .href;

for (const partitions of [127, 128, 129]) {
  test(
    `finishes a ${partitions}-partition append in a fresh process`,
    { skip: availableParallelism() < 2 },
    async (t) => {
      const root = await mkdtemp(join(tmpdir(), 'iceberg-worker-liveness-'));
      t.after(() => rm(root, { recursive: true, force: true }));
      const child = `
        import { LocalTable } from ${JSON.stringify(tableModule)};
        async function main() {
          const schema = {
            type: 'struct', 'schema-id': 0,
            fields: [
              { id: 1, name: 'id', type: 'int', required: true },
              { id: 2, name: 'shard', type: 'int', required: true },
            ],
          };
          const partitionSpec = {
            'spec-id': 0,
            fields: [{
              'source-id': 2, 'field-id': 1000,
              name: 'shard', transform: 'identity',
            }],
          };
          const table = await LocalTable.create(process.argv.at(-1), schema, {
            partitionSpec,
          });
          await table.append(Array.from({ length: ${partitions} }, (_, id) => ({
            id, shard: id,
          })));
          console.log('committed');
        }
        main().catch((error) => {
          console.error(error);
          process.exitCode = 1;
        });
      `;
      const result = spawnSync(
        process.execPath,
        evalArgs(child, root),
        { encoding: 'utf8', timeout: 30_000 },
      );
      assert.ifError(result.error);
      assert.equal(result.status, 0, result.stderr);
      assert.equal(result.stdout.trim(), 'committed', result.stderr);
      const reopened = await LocalTable.open(root);
      assert.equal(await reopened.countRows(), BigInt(partitions));
    },
  );
}
