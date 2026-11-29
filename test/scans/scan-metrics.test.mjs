import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { iterateTaskGroups } from '../../dist/entrypoints/scan.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';

test(
  'reports completed local plans and keeps metrics delivery independent of the scan',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-scan-metrics-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const empty = await LocalTable.create(dir, schema);
    const first = await empty.append([{ id: 1 }]);
    const table = await first.append([{ id: 20 }]);
    const reports = [];
    const where = { op: 'eq', column: 'id', value: 20 };
    const metricsReporter = async (report) => {
      reports.push(report);
      throw new Error('Reporter unavailable');
    };

    const [task] = await table.planFiles({ where, metricsReporter });
    assert.equal(reports.length, 1);
    const [report] = reports;
    assert.equal(report.snapshotId, table.metadata['current-snapshot-id']);
    assert.equal(report.tableLocation, table.metadata.location);
    assert.equal(report.schemaId, table.schema['schema-id']);
    assert.ok(report.planningDurationNs >= 0n);
    assert.equal(report.dataManifests, 2);
    assert.equal(report.skippedDataFiles, 1);
    assert.equal(report.resultDataFiles, 1);
    assert.equal(report.resultDeleteFiles, 0);
    assert.equal(report.totalDataFileBytes, task.file.fileSize);

    assert.deepEqual(
      await Array.fromAsync(table.scan({ where, metricsReporter })),
      [{ id: 20 }],
    );
    assert.equal(await table.countRows(), 2n);
    assert.equal(await table.countRows({ metricsReporter }), 2n);
    const groups = await Array.fromAsync(
      iterateTaskGroups(localFileIO, table.metadata, {
        where,
        metricsReporter,
      }),
    );
    assert.equal(groups.flat().length, 1);
    assert.deepEqual(
      reports.map((item) => item.resultDataFiles),
      [1, 1, 2, 1],
    );
  },
);
