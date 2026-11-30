import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { FileContent } from '../../dist/entrypoints/manifests.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { stringifyIcebergJson } from '../../dist/index.js';

test(
  'persists per-write engine provenance without inheriting it from parent snapshots',
  async (t) => {
    const path = await mkdtemp(join(tmpdir(), 'iceberg-snapshot-engine-'));
    t.after(() => rm(path, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const original = await LocalTable.create(path, schema);
    await assert.rejects(
      original.append([{ id: 1 }], { engineName: 12 }),
      /engineName must be a string/,
    );
    const first = await original.append([{ id: 2 }], {
      engineName: 'duckdb',
      engineVersion: '1.4.2',
    });
    const withVersion = await first.append([{ id: 3 }], {
      engineVersion: '5.1',
    });
    await withVersion.append([{ id: 4 }]);
    const [
      { summary: labeled },
      { summary: versionOnly },
      { summary: unlabeled },
    ] = (await LocalTable.open(path)).metadata.snapshots;
    assert.equal(labeled['engine-name'], 'duckdb');
    assert.equal(labeled['engine-version'], '1.4.2');
    assert.equal(labeled['total-records'], '1');
    assert.equal(versionOnly['engine-name'], undefined);
    assert.equal(versionOnly['engine-version'], '5.1');
    assert.equal(unlabeled['engine-name'], undefined);
    assert.equal(unlabeled['engine-version'], undefined);
    assert.equal(unlabeled['total-records'], '3');
  },
);

test(
  'tracks snapshot totals relative to the branch parent and keeps physical row counts',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-snapshot-totals-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    let table = await LocalTable.create(root, schema, { formatVersion: 3 });
    table = await table.append([{ id: 1n }, { id: 2n }, { id: 3n }]);
    const [{ file }] = await table.planFiles();
    const totals = (ref = 'main') =>
      Object.fromEntries(
        Object.entries(selectSnapshot(table.metadata, { ref }).summary).filter(
          ([key]) => key.startsWith('total-'),
        ),
      );
    assert.deepEqual(totals(), {
      'total-records': '3',
      'total-files-size': String(file.fileSize),
      'total-data-files': '1',
      'total-delete-files': '0',
      'total-position-deletes': '0',
      'total-equality-deletes': '0',
    });

    table = await table.setRef('audit', table.metadata['current-snapshot-id']);
    table = await table.append([{ id: 4n }]);
    const main = totals();
    table = await table.deletePositions([{ path: file.path, position: 0n }], {
      branch: 'audit',
    });
    table = await table.deleteEqual(['id'], [{ id: 3n }], { branch: 'audit' });
    const [{ deletes }] = await table.planFiles({ ref: 'audit' });
    const size = deletes.reduce(
      (sum, { file: deletion }) =>
        sum + (deletion.contentSize ?? deletion.fileSize),
      file.fileSize,
    );
    assert.deepEqual(totals('audit'), {
      'total-records': '3',
      'total-files-size': String(size),
      'total-data-files': '1',
      'total-delete-files': '2',
      'total-position-deletes': '1',
      'total-equality-deletes': '1',
    });
    assert.deepEqual(totals(), main);
    assert.deepEqual(await Array.fromAsync(table.scan({ ref: 'audit' })), [
      { id: 2n },
    ]);

    const equality = deletes.find(
      ({ file: deletion }) => deletion.content === FileContent.EqualityDeletes,
    ).file;
    table = await table.removeFiles([file.path], { branch: 'audit' });
    assert.deepEqual(totals('audit'), {
      'total-records': '0',
      'total-files-size': String(equality.fileSize),
      'total-data-files': '0',
      'total-delete-files': '1',
      'total-position-deletes': '0',
      'total-equality-deletes': '1',
    });
    assert.equal(await table.countRows({ ref: 'audit' }), 0n);
    assert.deepEqual(totals(), main);
  },
);

test(
  'reports file removals and retired position deletes in v1 through v3 snapshots',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-snapshot-removals-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    for (const formatVersion of [1, 2, 3]) {
      await t.test(`format v${formatVersion}`, async () => {
        const dir = join(root, String(formatVersion));
        let table = await LocalTable.create(dir, schema, { formatVersion });
        table = await table.append(
          [1n, 2n, 3n, 4n].map((id) => ({ id })),
          { maxRowsPerFile: 2, engineName: 'node' },
        );
        const tasks = await table.planFiles();
        assert.equal(tasks.length, 2);
        const paths = tasks.map(({ file }) => file.path);
        let removedSize = tasks.reduce(
          (sum, { file }) => sum + file.fileSize,
          0n,
        );
        if (formatVersion > 1) {
          table = await table.deletePositions(
            paths.map((path) => ({ path, position: 0n })),
          );
          const [first, second] = (await table.planFiles()).map(
            ({ deletes }) => deletes[0].file,
          );
          assert.equal(first.path, second.path);
          if (formatVersion === 3) {
            assert.notEqual(first.contentOffset, second.contentOffset);
            removedSize += first.contentSize + second.contentSize;
          } else {
            assert.equal(first.recordCount, 2n);
            removedSize += first.fileSize;
          }
        }
        await table.removeFiles(paths, { engineVersion: '24' });
        const { metadata } = await LocalTable.open(dir);
        assert.equal(metadata.snapshots[0].summary['engine-name'], 'node');
        const { summary } = selectSnapshot(metadata);
        assert.equal(summary.operation, 'delete');
        assert.equal(summary['engine-name'], undefined);
        assert.equal(summary['engine-version'], '24');
        assert.equal(summary['deleted-data-files'], '2');
        assert.equal(summary['deleted-records'], '4');
        assert.equal(summary['removed-files-size'], String(removedSize));
        assert.equal(
          summary['removed-delete-files'],
          ['0', '1', '2'][formatVersion - 1],
        );
        assert.equal(
          summary['removed-position-delete-files'],
          formatVersion === 2 ? '1' : undefined,
        );
        assert.equal(
          summary['removed-dvs'],
          formatVersion === 3 ? '2' : undefined,
        );
        assert.equal(
          summary['removed-position-deletes'],
          formatVersion > 1 ? '2' : undefined,
        );
        assert.equal(summary['total-files-size'], '0');
        assert.equal(summary['total-delete-files'], '0');
      });
    }
  },
);

test(
  'reports retired equality delete files and records after compaction',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-snapshot-equality-removals-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    let table = await LocalTable.create(root, schema, { formatVersion: 2 });
    table = await table.append([{ id: 1n }, { id: 2n }, { id: 3n }]);
    table = await table.deleteEqual(['id'], [{ id: 1n }, { id: 2n }]);
    const [{ file, deletes }] = await table.planFiles();
    table = await table.compact({ paths: [file.path] });
    const { summary } = selectSnapshot(table.metadata);
    assert.equal(summary.operation, 'replace');
    assert.equal(summary['removed-delete-files'], '1');
    assert.equal(summary['removed-equality-delete-files'], '1');
    assert.equal(summary['removed-equality-deletes'], '2');
    assert.equal(
      summary['removed-files-size'],
      String(file.fileSize + deletes[0].file.fileSize),
    );
    assert.equal(summary['total-equality-deletes'], '0');
    assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 3n }]);
  },
);

test(
  'preserves known snapshot totals when a legacy parent has missing or invalid metrics',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-legacy-snapshot-totals-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    let table = await (
      await LocalTable.create(root, schema)
    ).append([{ id: 1n }]);
    const metadata = structuredClone(table.metadata);
    selectSnapshot(metadata).summary = {
      operation: 'append',
      'total-data-files': '1',
      'total-delete-files': '-1',
      'total-files-size': 'unknown',
    };
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(metadata),
    );
    table = await (await LocalTable.open(root)).append([{ id: 2n }]);
    const { summary } = selectSnapshot(table.metadata);
    assert.deepEqual(
      Object.fromEntries(
        Object.entries(summary).filter(([key]) => key.startsWith('total-')),
      ),
      { 'total-data-files': '2' },
    );
    assert.equal(await table.countRows(), 2n);
  },
);
