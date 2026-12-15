import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  CommitConflictError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import {
  IcebergTable,
  RestCatalog,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { compare, createTable, row, schema } from './compact-fixture.mjs';

for (const formatVersion of [1, 2, 3]) {
  test(`plans and executes targeted compaction in v${formatVersion}`, async (
    t) => {
    let table = await createTable(t, formatVersion);
    table = await table.append([row(1), row(2), row(102)]);
    const first = (await table.planFiles())[0].file.path;
    assert.deepEqual((await table.planCompaction()).groups, []);
    assert.equal(await table.compact(), table);
    for (const id of [3, 4, 5, 6]) {
      table = await table.append([row(id), row(id + 100)]);
    }
    table = await table.append([row(901, 'west')]);
    if (formatVersion > 1) {
      table = await table.deletePositions([{ path: first, position: 0n }]);
    }
    const all = await table.planFiles();
    const dataPaths = new Set(all.map(({ file }) => file.path));
    const options = {
      selection: {
        where: {
          op: 'and',
          predicates: [
            { op: 'eq', column: 'region', value: 'east' },
            { op: 'lte', column: 'id', value: 5n },
          ],
        },
        minInputFiles: 2,
        maxFileGroupInputFiles: 2,
        maxFileGroupSizeBytes:
          all.reduce(
            (largest, { file }) =>
              file.fileSize > largest ? file.fileSize : largest,
            0n,
          ) * 2n,
      },
    };
    const reader = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(table.metadata),
      table.metadataLocation,
      {
        read(path, signal) {
          assert.ok(!dataPaths.has(path), 'planning should only read metadata');
          return localFileIO.read(path, signal);
        },
      },
    );
    const plan = await reader.planCompaction(options);
    const selected = new Set(plan.groups.flatMap((group) => group.paths));
    assert.deepEqual(
      plan.groups.map((group) => group.paths.length),
      [2, 2],
    );
    assert.equal(plan.inputFiles, 4);
    assert.equal(plan.skippedFiles, 2);
    assert.equal(
      plan.inputBytes,
      all
        .filter((task) => selected.has(task.file.path))
        .reduce((sum, task) => sum + task.file.fileSize, 0n),
    );
    assert.ok(
      plan.groups.every(
        (group) => group.inputBytes <= options.selection.maxFileGroupSizeBytes,
      ),
    );
    assert.ok(selected.has(first));
    const lineage = formatVersion === 3;
    const expected = (await Array.fromAsync(table.scan({ lineage }))).sort(
      compare,
    );
    const compacted = await table.compact({
      ...options,
      expectedSnapshotId: plan.snapshotId,
    });
    assert.deepEqual(
      (await Array.fromAsync(compacted.scan({ lineage }))).sort(compare),
      expected,
    );
    const files = await compacted.planFiles();
    assert.equal(files.length, 4);
    assert.ok(files.every((task) => !selected.has(task.file.path)));
    assert.equal(
      compacted.metadata.snapshots.at(-1).summary['removed-delete-files'],
      String(plan.removedDeleteFiles),
    );
    await assert.rejects(
      compacted.compact({ ...options, expectedSnapshotId: plan.snapshotId }),
      CommitConflictError,
    );
  });
}

for (const formatVersion of [2, 4]) {
  test(`compacts into a retained output partition spec in v${formatVersion}`,
    async (t) => {
    let table = await createTable(t, formatVersion);
    table = await table.append([row(1), row(2, 'west')]);
    table = await table.updatePartitionSpec([]);
    table = await table.append([row(3, 'west'), row(4), row(5, 'west')]);
    const lineage = formatVersion === 4;
    const before = (await Array.fromAsync(table.scan({ lineage }))).sort(
      compare,
    );
    const options = { outputSpecId: 0, selection: { rewriteAll: true } };
    const plan = await table.planCompaction(options);
    assert.equal(plan.inputFiles, 3);
    assert.equal(plan.outputSpecId, 0);
    await assert.rejects(
      table.planCompaction({ ...options, outputSpecId: 99 }),
      /Unknown compaction output partition spec 99/,
    );
    const compacted = await table.compact({
      ...options,
      clustering: { strategy: 'z-order', columns: ['id'] },
      partitionWriter: { mode: 'clustered' },
    });
    assert.equal(compacted.metadata['default-spec-id'], 1);
    const files = await compacted.planFiles();
    assert.ok(files.every((task) => task.specId === 0));
    assert.deepEqual(
      new Set(files.map(({ file }) => file.partition.region)),
      new Set(['east', 'west']),
    );
    assert.deepEqual(
      (await Array.fromAsync(compacted.scan({ lineage }))).sort(compare),
      before,
    );

    const retired = await compacted.updateSchema({
      ...schema,
      fields: schema.fields.slice(0, 1),
    });
    await assert.rejects(
      retired.compact(options),
      /output partition spec 0 has retired source columns/,
    );
  });
}

for (const strategy of ['z-order', 'hilbert']) {
  test(`clusters an entire rewrite group by ${strategy} before rolling files`,
    async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-cluster-compaction-'),
    );
    t.after(() => rm(directory, { force: true, recursive: true }));
    const columns = ['x', 'y', 'id'];
    const definition = {
      ...schema,
      fields: columns.map((name, i) => ({
        id: i + 1,
        name,
        type: 'long',
        required: true,
      })),
    };
    const input = Array.from({ length: 16 }, (_, i) => ({
      x: BigInt(i >> 2),
      y: BigInt(i & 3),
      id: BigInt(i),
    })).reverse();
    const minimum = -9223372036854775808n;
    const rows = input.map(({ x, y, id }) => ({
      x: x + minimum,
      y: y + minimum,
      id,
    }));
    const sortOrder = {
      'order-id': 1,
      fields: [
        {
          'source-id': 3,
          transform: 'identity',
          direction: 'desc',
          'null-order': 'nulls-last',
        },
      ],
    };
    let table = await LocalTable.create(directory, definition, {
      formatVersion: 3,
      sortOrder,
    });
    table = await table.append(rows, { maxRowsPerFile: 4 });
    const before = await Array.fromAsync(table.scan({ lineage: true }));
    const paths = (await table.planFiles()).map(({ file }) => file.path);
    const clustered = await table.compact({
      paths,
      clustering: { strategy, columns: ['x', 'y'] },
      maxRowsPerFile: 5,
    });
    assert.ok(
      (await clustered.planFiles()).every(({ file }) => file.sortOrderId === 0),
    );
    const result = await Array.fromAsync(clustered.scan({ lineage: true }));
    assert.deepEqual(result.toSorted(compare), before.toSorted(compare));

    const ids = result.map(({ id }) => Number(id));
    if (strategy === 'z-order') {
      assert.deepEqual(
        ids,
        [0, 1, 4, 5, 2, 3, 6, 7, 8, 9, 12, 13, 10, 11, 14, 15],
      );
    } else {
      for (let i = 1; i < result.length; i++) {
        const previous = result[i - 1];
        const current = result[i];
        assert.equal(
          Math.abs(Number(current.x - previous.x)) +
            Math.abs(Number(current.y - previous.y)),
          1,
        );
      }
    }
  });
}

test('uses file-scoped delete ratios to rewrite a single file', async (t) => {
  let table = await createTable(t, 3);
  table = await table.append([row(1), row(2), row(3)]);
  const path = (await table.planFiles())[0].file.path;
  table = await table.deletePositions([{ path, position: 1n }]);
  const plan = await table.planCompaction();
  assert.deepEqual(
    plan.groups.map((group) => group.paths),
    [[path]],
  );
  assert.equal(plan.removedDeleteFiles, 1);
  assert.equal(
    (await table.planCompaction({ selection: { deleteRatioThreshold: 0.5 } }))
      .inputFiles,
    0,
  );
  const rewritten = await table.compact();
  assert.deepEqual((await rewritten.planFiles())[0].deletes, []);
  assert.deepEqual(await Array.fromAsync(rewritten.scan()), [row(1), row(3)]);
});

test(
  'validates delete thresholds and plans empty path selections',
  async (t) => {
  let table = await createTable(t, 2);
  table = await table.append([row(1)]);

  await assert.rejects(
    table.planCompaction({ selection: { deleteFileThreshold: -1 } }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    table.planCompaction({ selection: { deleteRatioThreshold: 0 } }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    table.planCompaction({ branch: 'unknown' }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const forced = await table.planCompaction({
    targetFileSizeBytes: 1024n,
    selection: { deleteFileThreshold: 0 },
  });
  assert.equal(forced.inputFiles, 1);
  assert.equal((await table.planCompaction({ paths: [] })).inputFiles, 0);

  const [data] = await table.planFiles();
  table = await table.deletePositions([
    { path: data.file.path, position: 0n },
  ]);
  const deleteRatio = await table.planCompaction({
    selection: { deleteFileThreshold: 2, deleteRatioThreshold: 1 },
  });
  assert.equal(deleteRatio.inputFiles, 1);
  },
);

test('caps eligible v1 compaction groups before ordering the work', async (
  t) => {
  let table = await createTable(t, 1);
  for (const id of [1, 2, 3, 4, 5]) {
    table = await table.append([row(id)]);
  }
  const all = await table.planFiles();
  const selection = { minInputFiles: 2, maxFileGroupInputFiles: 2 };
  const uncapped = await table.planCompaction({ selection });
  assert.deepEqual(
    uncapped.groups.map((group) => group.paths.length),
    [2, 2],
  );
  const options = {
    selection: {
      ...selection,
      maxFilesToRewrite: 3,
      rewriteJobOrder: 'files-asc',
    },
  };
  const plan = await table.planCompaction(options);
  const first = uncapped.groups[1].paths[0];
  const firstBytes = all.find((task) => task.file.path === first).file.fileSize;
  assert.deepEqual(plan.groups, [
    { id: 0, paths: [first], inputBytes: firstBytes },
    {
      id: 1,
      paths: uncapped.groups[0].paths,
      inputBytes: uncapped.groups[0].inputBytes,
    },
  ]);
  assert.equal(plan.inputFiles, 3);
  assert.equal(plan.skippedFiles, 2);
  assert.equal(plan.inputBytes, firstBytes + uncapped.groups[0].inputBytes);
  for (const [rewriteJobOrder, groups] of [
    ['files-desc', [...plan.groups].reverse()],
    [
      'bytes-asc',
      [...plan.groups].sort((a, b) => Number(a.inputBytes - b.inputBytes)),
    ],
    [
      'bytes-desc',
      [...plan.groups]
        .reverse()
        .sort((a, b) => Number(b.inputBytes - a.inputBytes)),
    ],
  ]) {
    const ordered = await table.planCompaction({
      selection: { ...options.selection, rewriteJobOrder },
    });
    assert.deepEqual(
      ordered.groups.map(({ paths, inputBytes }) => ({ paths, inputBytes })),
      groups.map(({ paths, inputBytes }) => ({ paths, inputBytes })),
    );
    assert.deepEqual(ordered.groups.map(({ id }) => id), [0, 1]);
  }
  await assert.rejects(
    table.planCompaction({ selection: { maxFilesToRewrite: 0 } }),
    /maxFilesToRewrite must be a positive integer/,
  );
  await assert.rejects(
    table.planCompaction({ selection: { rewriteJobOrder: 'unsupported' } }),
    /Invalid rewriteJobOrder/,
  );
  const compacted = await table.compact({
    ...options,
    expectedSnapshotId: plan.snapshotId,
  });
  const rewritten = new Set(plan.groups.flatMap((group) => group.paths));
  const remaining = new Set(
    (await compacted.planFiles()).map((task) => task.file.path),
  );
  for (const { file } of all) {
    assert.equal(remaining.has(file.path), !rewritten.has(file.path));
  }
  assert.equal(remaining.size, 4);
  assert.deepEqual(
    (await Array.fromAsync(compacted.scan())).sort(compare),
    [1, 2, 3, 4, 5].map((id) => row(id)),
  );
});

test(
  'preserves stored and inherited v3 lineage across compacted file boundaries',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-compaction-lineage-'),
    );
    t.after(() => rm(directory, { force: true, recursive: true }));
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 3,
      properties: {
        'write.parquet.page-row-limit': '2',
      },
    });
    table = await table.append([1, 2, 3, 4, 5].map((id) => row(id)));
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 2n },
      { region: 'west' },
    );
    table = await table.append(
      [6, 7, 8, 9, 10, 11].map((id) => row(id)),
      { maxRowsPerFile: 4 },
    );
    const expected = (
      await Array.fromAsync(table.scan({ lineage: true }))
    ).sort(compare);

    const compacted = await table.compact({
      selection: { rewriteAll: true },
      maxRowsPerFile: 4,
    });
    assert.deepEqual(
      (await compacted.planFiles())
        .map(({ file }) => Number(file.recordCount))
        .sort(),
      [3, 4, 4],
    );
    assert.deepEqual(
      (await Array.fromAsync(compacted.scan({ lineage: true }))).sort(compare),
      expected,
    );
  },
);

test('previews REST compaction through client-side planning', async (t) => {
  let table = await createTable(t, 2);
  table = await table.append([row(1)]);
  table = await table.append([row(2)]);
  const requests = [];
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    fileIO: () => localFileIO,
    async fetch(url, request) {
      requests.push(request.method);
      return new Response(
        stringifyIcebergJson(
          url.pathname === '/v1/config'
            ? {}
            : {
                metadata: table.metadata,
                'metadata-location': table.metadataLocation,
              },
        ),
      );
    },
  });
  const options = {
    selection: {
      minInputFiles: 2,
      maxFilesToRewrite: 1,
      rewriteJobOrder: 'bytes-desc',
    },
  };
  const restPlan = await catalog.planCompaction(
    { namespace: ['test'], name: 'table' },
    options,
  );
  const localPlan = await table.planCompaction(options);
  const withoutPlanId = (plan) => Object.fromEntries(
    Object.entries(plan).filter(([key]) => key !== 'planId'),
  );
  assert.notEqual(restPlan.planId, localPlan.planId);
  assert.deepEqual(withoutPlanId(restPlan), withoutPlanId(localPlan));
  assert.deepEqual(requests, ['GET', 'GET']);
});
