import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable, stringifyIcebergJson } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { AlphaThetaSketch, compactThetaEstimate }
  from '../../dist/metrics/theta.js';

const type = 'apache-datasketches-theta-v1';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'key', type: 'string', required: true }],
};
const exactV3 = Buffer.from(
  'AgMDAAAazJMEAAAAAACAP+VrYe7IgEQgxLGJ9r/9biUBGj9Jd9i0ZxZVPJzFIrlr',
  'base64',
);
const exactV4 = Buffer.from(
  'AQQDPwEazJMEQIkBkdzC18oUqfPcIKEXfhIu1bqVq0HoQESk5S/TsVA=',
  'base64',
);
const values = [
  'north',
  'north',
  'north',
  'north',
  'south',
  'east',
  'west',
  'west',
];
const where = { op: 'in', column: 'KEY', values: ['north', 'north', 'south'] };

async function initialTable(t) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-puffin-estimates-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const table = await LocalTable.create(dir, schema, { formatVersion: 3 });
  return table.append(values.map((key) => ({ key })));
}

function tracked(table, metadata = table.metadata, deny = false) {
  const reads = [];
  const read = (path) => {
    if (!path.endsWith('.puffin')) {
      return;
    }
    reads.push(path);
    if (deny) {
      throw new Error('Puffin read denied');
    }
  };
  const io = {
    async read(path) {
      read(path);
      return localFileIO.read(path);
    },
    async readRange(path, offset, length, size, signal) {
      read(path);
      return localFileIO.readRange(path, offset, length, size, signal);
    },
    size: localFileIO.size,
  };
  return {
    reads,
    table: IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata),
      table.metadataLocation,
      io,
    ),
  };
}

function reportRequest(options = {}) {
  const { promise, resolve } = Promise.withResolvers();
  return {
    promise,
    options: {
      metricsReporter: resolve,
      where,
      caseSensitive: false,
      ...options,
    },
  };
}

test(
  'decodes compact DataSketches theta v3 and compressed v4 preambles',
  () => {
    // Apache DataSketches Java 6.2.0 Alpha output with the default seed.
    assert.equal(
      compactThetaEstimate(Buffer.from('AQMDAAAeAAA=', 'base64')),
      0n,
    );
    assert.equal(
      compactThetaEstimate(Buffer.from('AQMDAAAazJPla2HuyIBEIA==', 'base64')),
      1n,
    );
    assert.equal(compactThetaEstimate(exactV3), 4n);
    assert.equal(compactThetaEstimate(exactV4), 4n);
    assert.equal(compactThetaEstimate(exactV4.subarray(0, -1)), undefined);
    const unsupported = Buffer.from(exactV3);
    unsupported[1] = 5;
    assert.equal(compactThetaEstimate(unsupported), undefined);
    const sketch = new AlphaThetaSketch();
    for (let id = 0; id < 10_000; id++) {
      sketch.update(Buffer.from(String(id)));
    }
    const { data } = sketch.compact();
    assert.equal(data[0], 3);
    const estimate = compactThetaEstimate(data);
    assert.ok(estimate > 9000n && estimate < 11_000n);
  },
);

test(
  'uses snapshot-matched metadata NDV without reading the Puffin file',
  async (t) => {
    const written = await (
      await initialTable(t)
    ).writeTableStatistics([
      { type, fields: [1], data: Buffer.of(0), properties: { ndv: '4' } },
    ]);
    const { table, reads } = tracked(written, undefined, true);
    const requested = reportRequest({ estimateRows: true });
    assert.equal((await table.planFiles(requested.options)).length, 1);
    assert.equal((await requested.promise).estimatedRows, 4n);
    assert.deepEqual(reads, []);
    assert.equal(await table.countRows({ where, caseSensitive: false }), 5n);
    const rows = await Array.fromAsync(
      table.scan({ where, caseSensitive: false }),
    );
    assert.equal(rows.length, 5);
    assert.deepEqual(reads, []);
  },
);

test(
  'reads only opt-in matching sketch estimates and ignores stale or unavailable statistics',
  async (t) => {
    const written = await (
      await initialTable(t)
    ).writeTableStatistics([
      { type: 'other', fields: [1], data: Buffer.of(0) },
      { type, fields: [1], data: exactV4, 'compression-codec': 'zstd' },
    ]);
    const { table, reads } = tracked(written);
    const ordinary = reportRequest();
    assert.equal((await table.planFiles(ordinary.options)).length, 1);
    assert.equal((await ordinary.promise).estimatedRows, undefined);
    assert.deepEqual(reads, []);
    const estimate = reportRequest({
      estimateRows: true,
      where: {
        op: 'eq',
        left: { type: 'literal', value: 'north' },
        right: { type: 'reference', id: 1 },
      },
    });
    assert.equal(
      (await Array.fromAsync(table.iterateTaskGroups(estimate.options))).length,
      1,
    );
    assert.equal((await estimate.promise).estimatedRows, 2n);
    assert.equal(reads.length, 4);

    for (const update of [
      (blob) => {
        blob['sequence-number'] = 0n;
      },
      (blob) => {
        blob['snapshot-id'] = 0n;
      },
      (blob) => {
        blob.fields = [1, 2];
      },
    ]) {
      const metadata = structuredClone(written.metadata);
      update(metadata.statistics[0]['blob-metadata'][1]);
      const stale = tracked(written, metadata);
      const requested = reportRequest({ estimateRows: true });
      assert.equal((await stale.table.planFiles(requested.options)).length, 1);
      assert.equal((await requested.promise).estimatedRows, undefined);
      assert.deepEqual(stale.reads, []);
    }
    const unsupported = reportRequest({
      estimateRows: true,
      where: { op: 'gt', column: 'key', value: 'north' },
    });
    await table.planFiles(unsupported.options);
    assert.equal((await unsupported.promise).estimatedRows, undefined);
    assert.equal(reads.length, 4);
    const denied = tracked(written, undefined, true);
    const missing = reportRequest({ estimateRows: true });
    await denied.table.planFiles(missing.options);
    assert.equal((await missing.promise).estimatedRows, undefined);
    assert.ok(denied.reads.length > 0);
    assert.equal(
      await denied.table.countRows({ where, caseSensitive: false }),
      5n,
    );
  },
);
