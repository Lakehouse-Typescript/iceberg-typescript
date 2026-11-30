import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { stringifyIcebergJson } from '../../dist/index.js';

const id = { id: 1, name: 'id', type: 'int', required: true };
const part = { id: 2, name: 'p', type: 'int', required: true };
const schema = (fields) => ({ type: 'struct', 'schema-id': 0, fields });
const partitionSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'p', transform: 'identity' },
  ],
};
const visible = async (table, ref) =>
  (await Array.fromAsync(table.scan({ ref })))
    .map((row) => row.id)
    .sort((a, b) => a - b);

for (const formatVersion of [2, 3]) {
  for (const retainIntSchema of [false, true]) {
    test(`v${formatVersion} scopes equality deletes after expiry with ${
      retainIntSchema ? 'only int' : 'no'} source schema`, async (t) => {
      const directory = await mkdtemp(
        join(tmpdir(), 'iceberg-historical-equality-delete-'),
      );
      t.after(() => rm(directory, { recursive: true, force: true }));
      let table = await LocalTable.create(directory, schema([id, part]), {
        formatVersion,
        partitionSpec,
        properties: { 'commit.manifest-merge.enabled': 'false' },
      });
      table = await table.append([
        { id: 1, p: 7 },
        { id: 4, p: 7 },
      ]);
      const intSchema = table.schema;
      if (retainIntSchema) {
        table = await table.setRef(
          'before_promotion',
          table.metadata['current-snapshot-id'],
          'tag',
        );
      }
      table = await table.updateSchema(
        schema([id, { ...part, name: 'promoted', type: 'long' }]),
      );
      table = await table.append([
        { id: 2, promoted: 3_000_000_000n },
        { id: 5, promoted: 3_000_000_000n },
        { id: 6, promoted: 7n },
      ]);
      table = await table.updatePartitionSpec([]);
      table = await table.updateSchema(schema([id]));
      table = await table.append([{ id: 2 }, { id: 3 }]);
      table = await table.expireSnapshots({
        olderThan: Number.MAX_SAFE_INTEGER,
        retainLast: 1,
      });
      const metadata = structuredClone(table.metadata);
      metadata.schemas = retainIntSchema
        ? [intSchema, table.schema]
        : [table.schema];
      await writeFile(
        new URL(table.metadataLocation),
        stringifyIcebergJson(metadata),
      );
      table = await LocalTable.open(directory);
      table = await table.setRef(
        'audit',
        table.metadata['current-snapshot-id'],
      );
      let oldReads = 0;
      let promotedReads = 0;
      table = await table.deleteEqual(
        ['id'],
        [
          {
            id: 1,
            get p() {
              oldReads++;
              return 7;
            },
          },
          {
            id: 6,
            get promoted() {
              promotedReads++;
              return 7n;
            },
          },
          { id: 2, promoted: 3_000_000_000n },
        ],
        {
          partitionSpec: 0,
          branch: 'audit',
          format: formatVersion === 2 ? 'avro' : 'parquet',
        },
      );
      assert.equal(oldReads, 1);
      assert.equal(promotedReads, 1);
      const files = await Array.fromAsync(
        table.scanMetadata('delete_files', { ref: 'audit' }),
      );
      assert.deepEqual(
        files
          .map((file) => [file.spec_id, file.partition.p, file.record_count])
          .sort(),
        [
          [0, 3_000_000_000n, 1n],
          [0, 7n, 2n],
        ],
      );
      assert.deepEqual(await visible(table, 'audit'), [2, 3, 4, 5]);
      assert.deepEqual(await visible(table), [1, 2, 2, 3, 4, 5, 6]);
      if (retainIntSchema) {
        assert.deepEqual(await visible(table, 'before_promotion'), [1, 4]);
      }
    });
  }
}
