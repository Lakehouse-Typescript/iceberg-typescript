import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { selectSnapshot } from '../../../dist/entrypoints/metadata.js';
import { create, read, row, schema } from '../snapshot-refs-fixture.mjs';

test(
  'counts distinct partitions changed by data files and delete files',
  async (t) => {
    const path = await mkdtemp(join(tmpdir(), 'iceberg-snapshot-summary-'));
    t.after(() => rm(path, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'region', type: 'string', required: false },
      ],
    };
    let table = await LocalTable.create(path, definition, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'region',
            transform: 'identity',
          },
        ],
      },
    });
    const changed = () =>
      selectSnapshot(table.metadata).summary['changed-partition-count'];
    table = await table.append([
      { id: 1n, region: 'EU' },
      { id: 2n, region: 'EU' },
      { id: 3n, region: 'US' },
    ]);
    assert.equal(changed(), '2');
    table = await table.replacePartitions([
      { id: 4n, region: 'EU' },
      { id: 5n, region: null },
    ]);
    assert.equal(changed(), '2');
    const tasks = await table.planFiles();
    table = await table.deletePositions(
      tasks
        .filter(({ file }) => file.partition.region !== null)
        .map(({ file }) => ({ path: file.path, position: 0n })),
    );
    assert.equal(changed(), '2');
    table = await table.removeFiles(
      tasks
        .filter(({ file }) => file.partition.region === 'EU')
        .map(({ file }) => file.path),
    );
    assert.equal(changed(), '1');

    const unpartitioned = await create(t);
    assert.equal(
      selectSnapshot((await unpartitioned.append([row(1)])).metadata).summary[
        'changed-partition-count'
      ],
      '1',
    );
  },
);

test(
  'counts typed partition values and separates partition specs in snapshot summaries',
  async (t) => {
    const path = await mkdtemp(join(tmpdir(), 'iceberg-snapshot-summary-'));
    t.after(() => rm(path, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'region', type: 'string', required: false },
      ],
    };
    let table = await LocalTable.create(path, definition, {
      properties: { 'write.summary.partition-limit': '2' },
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'region',
            transform: 'identity',
          },
        ],
      },
    });
    const changed = () =>
      selectSnapshot(table.metadata).summary['changed-partition-count'];
    table = await table.append([
      { id: 1n, region: null },
      { id: 2n, region: 'null' },
    ]);
    assert.equal(changed(), '2');
    assert.match(
      selectSnapshot(table.metadata).summary['partitions.region=null'],
      /(^|,)added-records=2(,|$)/,
    );
    table = await table.updatePartitionSpec([
      { 'source-id': 2, name: 'region', transform: 'truncate[1]' },
    ]);
    table = await table.append([{ id: 3n, region: null }]);
    const files = await table.planFiles();
    table = await table.removeFiles(
      files
        .filter(({ file }) => file.partition.region === null)
        .map(({ file }) => file.path),
    );
    assert.equal(changed(), '2');
    assert.match(
      selectSnapshot(table.metadata).summary['partitions.region=null'],
      /(^|,)deleted-records=2(,|$)/,
    );
    assert.deepEqual(await read(table, { columns: ['id'] }), [row(2)]);
  },
);

test(
  'writes per-partition changes when the configured summary limit includes every changed partition',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-partition-summary-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'region', type: 'string', required: true },
      ],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'region',
          transform: 'identity',
        },
      ],
    };
    const region = 'x / y';
    const key = 'partitions.region=x+%2F+y';
    for (const formatVersion of [2, 3]) {
      await t.test(`v${formatVersion}`, async () => {
        const initial = await LocalTable.create(
          join(root, String(formatVersion)),
          definition,
          { formatVersion, partitionSpec },
        );
        const unconfigured = await initial.append([{ id: 1n, region }], {
          format: 'avro',
        });
        assert.equal(
          selectSnapshot(unconfigured.metadata).summary[key],
          undefined,
        );
        let table = await unconfigured.updateProperties({
          'write.summary.partition-limit': '1',
        });
        const summary = () => selectSnapshot(table.metadata).summary;
        table = await table.append(
          [
            { id: 2n, region },
            { id: 3n, region },
          ],
          { format: 'avro' },
        );
        assert.equal(summary()['partition-summaries-included'], 'true');
        assert.equal(
          summary()[key],
          `added-data-files=1,added-records=2,added-files-size=${summary(
            )['added-files-size']}`,
        );

        table = await table.deleteEqual(['id'], [{ id: 1n, region }], {
          partitionSpec: 'current',
        });
        assert.equal(
          summary()[key],
          'added-equality-delete-files=1,added-delete-files=1,added-files-s' +
            'ize=' +
            `${summary()['added-files-size']}` +
            ',added-equality-deletes=1',
        );
        const task = (await table.planFiles()).find(
          ({ file }) => file.recordCount === 2n,
        );
        table = await table.deletePositions([
          { path: task.file.path, position: 0n },
        ]);
        const addedDelete =
          formatVersion === 2
            ? 'added-position-delete-files=1,added-delete-files=1'
            : 'added-delete-files=1,added-dvs=1';
        assert.equal(
          summary()[key],
          `${addedDelete},added-files-size=${summary()['added-files-size']
            },added-position-deletes=1`,
        );
        table = await table.removeFiles([task.file.path]);
        assert.match(summary()[key], /(^|,)deleted-records=2(,|$)/);
        assert.match(summary()[key], /(^|,)removed-position-deletes=1(,|$)/);

        table = await table.append(
          [
            { id: 4n, region },
            { id: 5n, region: 'other' },
          ],
          { format: 'avro' },
        );
        assert.equal(summary()['changed-partition-count'], '2');
        assert.equal(summary()['partition-summaries-included'], undefined);
        assert.ok(
          Object.keys(summary()).every((key) => !key.startsWith('partitions.')),
        );
      });
    }
  },
);
