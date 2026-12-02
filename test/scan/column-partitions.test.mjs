import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { buildInitialMetadata } from '../../dist/metadata/index.js';
import { runLocalColumnPartitions } from
  '../../dist/scan/column-partitions.js';

const schema = {
  'schema-id': 0,
  type: 'struct',
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};
const mib = 1024n * 1024n;

function files(count, size, format = 'PARQUET') {
  return Array.from({ length: count }, (_, index) => ({
    file: {
      filePath: `file:///warehouse/data-${index}.parquet`,
      format,
      fileSize: size,
      recordCount: 1n,
      specId: 0,
      partition: [],
      content: 0,
    },
    specId: 0,
    snapshotId: null,
    dataSequenceNumber: 0n,
    fileSequenceNumber: null,
    deletes: [],
  }));
}

test('column partition runner checks capability gates before planning files',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-column-partitions-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const metadata = buildInitialMetadata(
      'file:///warehouse/events/',
      schema,
      { formatVersion: 2, now: 1 },
    ).metadata;
    let planCalls = 0;
    const table = {
      metadata,
      async planFiles() {
        planCalls++;
        return files(2, 20n * mib);
      },
    };
    const source = pathToFileURL(import.meta.filename);
    const unsupported = await runLocalColumnPartitions(
      table,
      metadata.location,
      { limit: 1 },
      source,
      {},
    );
    assert.equal(unsupported, undefined);
    assert.equal(await runLocalColumnPartitions(
      table,
      metadata.location,
      {},
      new URL('https://catalog.invalid/program.mjs'),
      {},
    ), undefined);
    assert.equal(await runLocalColumnPartitions(
      table,
      metadata.location,
      {},
      pathToFileURL(join(root, 'missing.mjs')),
      {},
    ), undefined);
    const controller = new AbortController();
    controller.abort();
    await assert.rejects(runLocalColumnPartitions(
      table,
      metadata.location,
      { signal: controller.signal },
      source,
      {},
    ), (error) => error?.name === 'AbortError');
    assert.equal(planCalls, 0);
  },
);

test('column partition runner returns for unsupported and undersized plans',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-column-partitions-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const metadata = buildInitialMetadata(
      'file:///warehouse/events/',
      schema,
      { formatVersion: 2, now: 1 },
    ).metadata;
    const program = join(root, 'program.mjs');
    await writeFile(program, 'export async function run() { return 1; }');
    const requests = [
      files(2, 20n * mib, 'AVRO'),
      files(2, 10n * mib),
      files(1, 64n * mib),
    ];
    for (const planned of requests) {
      const table = { metadata, async planFiles() { return planned; } };
      assert.equal(await runLocalColumnPartitions(
        table,
        metadata.location,
        {},
        pathToFileURL(program),
        {},
      ), undefined);
    }
  },
);

test('column partition runner dispatches worker batches and observers',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-column-partitions-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const metadata = buildInitialMetadata(
      'file:///warehouse/events/',
      schema,
      { formatVersion: 2, now: 1 },
    ).metadata;
    const program = join(root, 'program.mjs');
    await writeFile(program,
      'export async function run(_batches, input) { ' +
        'await new Promise((resolve) => setTimeout(resolve, 10)); ' +
        'return input.value; }');
    const planned = files(2, 20n * mib);
    const reports = [];
    const rowCounts = [];
    const table = {
      metadata,
      async planFiles(options) {
        options.metricsReporter?.({ scannedDataManifests: 1 });
        return planned;
      },
    };
    const result = await runLocalColumnPartitions(
      table,
      metadata.location,
      {},
      pathToFileURL(program),
      { value: 'partitioned' },
      {
        metricsReporter: async (value) => reports.push(value),
        readObserver: () => {},
        dataFileObserver: () => {},
        partitionRows: (value) => rowCounts.push(value),
      },
    );
    assert.deepEqual(result, ['partitioned', 'partitioned']);
    assert.deepEqual(reports, [{ scannedDataManifests: 1 }]);
    assert.deepEqual(rowCounts, [0n, 0n]);
  },
);
