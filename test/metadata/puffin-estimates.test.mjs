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
const maxLong = (1n << 63n) - 1n;

function compactV3({
  words = 2,
  retained = 1,
  flags = 0x1a,
  theta = maxLong,
  bigEndian = false,
  length = (words + retained) * 8,
  seed = exactV3.readUInt16LE(6),
  version = 3,
  family = 3,
} = {}) {
  const data = Buffer.alloc(length);
  data[0] = words;
  data[1] = version;
  data[2] = family;
  data[5] = flags;
  if (length >= 8 && (flags & 4) === 0) {
    if (bigEndian) {
      data.writeUInt16BE(seed, 6);
    } else {
      data.writeUInt16LE(seed, 6);
    }
  }
  if (words > 1 && length >= 12) {
    if (bigEndian) {
      data.writeInt32BE(retained, 8);
    } else {
      data.writeInt32LE(retained, 8);
    }
  }
  if (words === 3 && length >= 24) {
    if (bigEndian) {
      data.writeBigUInt64BE(theta, 16);
    } else {
      data.writeBigUInt64LE(theta, 16);
    }
  }
  return data;
}

function compactV4({
  words = 1,
  flags = 0x1a,
  entryBits = 8,
  countBytes = 1,
  retained = 1,
  theta = maxLong,
  length = words * 8 + countBytes + Math.ceil(entryBits * retained / 8),
} = {}) {
  const data = Buffer.alloc(length);
  data[0] = words;
  data[1] = 4;
  data[2] = 3;
  data[3] = entryBits;
  data[4] = countBytes;
  data[5] = flags;
  if (length >= 8 && (flags & 4) === 0) {
    data.writeUInt16LE(exactV3.readUInt16LE(6), 6);
  }
  if (words === 2 && length >= 16) {
    data.writeBigUInt64LE(theta, 8);
  }
  const offset = words * 8;
  if (
    countBytes > 0 && countBytes <= 4 &&
    length >= offset + countBytes
  ) {
    data.writeUIntLE(retained, offset, countBytes);
  }
  return data;
}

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
    sketch.update(Buffer.alloc(32, 0x5a));
    const { data } = sketch.compact();
    assert.equal(data[0], 3);
    const estimate = compactThetaEstimate(data);
    assert.ok(estimate > 9000n && estimate < 11_000n);
  },
);

test('rejects malformed compact theta v3 preambles', () => {
  assert.equal(
    compactThetaEstimate(compactV3({ words: 1, length: 16 })),
    1n,
  );
  assert.equal(
    compactThetaEstimate(compactV3({ words: 1, flags: 0x0a, length: 16 })),
    undefined,
  );
  assert.equal(compactThetaEstimate(Buffer.alloc(7)), undefined);
  assert.equal(compactThetaEstimate(compactV3({ family: 4 })), undefined);
  assert.equal(compactThetaEstimate(compactV3({ flags: 0x02 })), undefined);
  assert.equal(compactThetaEstimate(compactV3({ version: 5 })), undefined);
  assert.equal(
    compactThetaEstimate(compactV3({ version: 4, flags: 0x1b })),
    undefined,
  );
  assert.equal(
    compactThetaEstimate(compactV3({ seed: exactV3.readUInt16LE(6) + 1 })),
    undefined,
  );
  assert.equal(
    compactThetaEstimate(compactV3({ words: 2, flags: 0x1e, length: 8 })),
    undefined,
  );
  assert.equal(compactThetaEstimate(compactV3({ words: 4, length: 8 })),
    undefined);
  assert.equal(compactThetaEstimate(compactV3({ words: 3, length: 8 })),
    undefined);
  assert.equal(compactThetaEstimate(compactV3({ retained: -1 })), undefined);
  assert.equal(compactThetaEstimate(compactV3({ length: 32 })), undefined);
  assert.equal(
    compactThetaEstimate(compactV3({ words: 3, theta: 0n })),
    undefined,
  );
  assert.equal(
    compactThetaEstimate(compactV3({ words: 3, theta: 1n << 63n })),
    undefined,
  );
  assert.equal(
    compactThetaEstimate(compactV3({
      words: 3, bigEndian: true, flags: 0x1b,
    })),
    1n,
  );
});

test('validates compact theta v4 counts, flags, and theta values', () => {
  assert.equal(compactThetaEstimate(compactV4({ flags: 0x0a })), undefined);
  assert.equal(compactThetaEstimate(compactV4({ flags: 0x1e })), undefined);
  assert.equal(compactThetaEstimate(compactV4({ words: 3 })), undefined);
  assert.equal(compactThetaEstimate(compactV4({ entryBits: 0 })), undefined);
  assert.equal(compactThetaEstimate(compactV4({ entryBits: 64 })), undefined);
  assert.equal(compactThetaEstimate(compactV4({ countBytes: 0 })), undefined);
  assert.equal(compactThetaEstimate(compactV4({ countBytes: 5 })), undefined);
  assert.equal(compactThetaEstimate(compactV4({ length: 8 })), undefined);
  assert.equal(compactThetaEstimate(compactV4({ retained: 0 })), undefined);
  assert.equal(
    compactThetaEstimate(compactV4({
      words: 1, countBytes: 4, retained: 0x80000000, length: 12,
    })),
    undefined,
  );
  assert.equal(compactThetaEstimate(compactV4({ length: 17 })), undefined);
  assert.equal(compactThetaEstimate(compactV4({ words: 2, theta: 0n })),
    undefined);
  assert.equal(
    compactThetaEstimate(compactV4({ words: 2, theta: 1n << 63n })),
    undefined,
  );
  assert.equal(compactThetaEstimate(compactV4({ words: 2 })), 1n);
});

test('compacts empty, single, and multi-entry alpha theta sketches', () => {
  const empty = new AlphaThetaSketch();
  empty.update(Buffer.alloc(0));
  assert.equal(empty.compact().estimate, 0n);

  const single = new AlphaThetaSketch();
  single.update(Buffer.from('single'));
  single.update(Buffer.from('single'));
  const singleResult = single.compact();
  assert.equal(singleResult.data[0], 1);
  assert.equal(singleResult.estimate, 1n);

  const multiple = new AlphaThetaSketch();
  multiple.update(Buffer.from('first'));
  multiple.update(Buffer.from('second'));
  const multipleResult = multiple.compact();
  assert.equal(multipleResult.data[0], 2);
  assert.equal(multipleResult.estimate, 2n);

  const pruned = new AlphaThetaSketch();
  for (let id = 0; id < 12_000; id++) {
    pruned.update(Buffer.from(`pruned-${id}`));
  }
  assert.equal(pruned.compact().data[0], 3);

  const saturated = new AlphaThetaSketch();
  saturated.theta = 1n;
  saturated.hashes.add(0n);
  assert.equal(saturated.compact().estimate, maxLong);
});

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
