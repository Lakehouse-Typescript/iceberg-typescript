import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parquetMetadata } from '../parquet/parquet-fixtures.mjs';
import { FileContent } from '../../dist/entrypoints/manifests.js';
import { decodeParquet } from '../../dist/entrypoints/parquet.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { candidateFilter } from '../../dist/write/merge/source.js';
import { bindPredicate } from '../../dist/predicate/index.js';
import { prepareMerge } from '../../dist/write/merge/index.js';
import { readPositionDeletes } from '../../dist/scan/index.js';
import { local, read, row, schema, snapshot } from './merge-fixture.mjs';

test('merges into v4 by its migrated primary key and writes ORC files', async (
  t) => {
  let table = await local(t, {
    formatVersion: 3,
    properties: { 'write.format.default': 'orc' },
  });
  table = await table.append([row(1, 'a', 1), row(2, 'a', 2)]);
  const before = snapshot(table);
  table = await (await table.upgrade(4)).mergeInto([row(2, 'a', 20)]);
  assert.deepEqual(await read(table), [row(1, 'a', 1), row(2, 'a', 20)]);
  assert.ok(
    (await table.planFiles()).every((task) => task.file.format === 'ORC'),
  );
  const images = await Array.fromAsync(
    table.scanChanges({ fromSnapshotExclusive: before, computeUpdates: true }),
  );
  assert.deepEqual(
    images.map(({ type, row: record }) => [type, record]),
    [
      ['UPDATE_BEFORE', row(2, 'a', 2)],
      ['UPDATE_AFTER', row(2, 'a', 20)],
    ],
  );
});

for (const [formatVersion, mode] of [
  [1, 'copy-on-write'],
  [2, 'copy-on-write'],
  [3, 'copy-on-write'],
  [2, 'merge-on-read'],
  [3, 'merge-on-read'],
]) {
  test(`merges updates, deletes, and inserts in v${formatVersion} with ${mode}`,
    async (t) => {
    let table = await local(t, {
      formatVersion,
      properties: { 'write.merge.mode': mode },
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'part',
            transform: 'identity',
          },
        ],
      },
    });
    table = await table.append([
      row(1, 'a', 1),
      row(2, 'a', 2),
      row(3, 'b', 3),
      row(9, 'a', 9),
    ]);
    const paths = new Map(
      (await table.planFiles()).map((task) => [
        task.file.partition.part,
        task.file.path,
      ]),
    );
    if (formatVersion !== 1) {
      table = await table.deletePositions([
        { path: paths.get('a'), position: 2 },
      ]);
    }
    const previous = snapshot(table);
    const length = table.metadata.snapshots.length;
    const original = await read(table);
    const beforeLineage =
      formatVersion === 3 ? await read(table, { lineage: true }) : [];
    const matched = [];
    table = await table.mergeInto(
      [
        { id: 1, region: 'moved', increment: 10 },
        { id: 2n, remove: true },
        row(4, 'new', 4),
      ],
      {
        async whenMatched(target, source) {
          matched.push(target.id);
          if (source.remove) {
            return { action: 'delete' };
          }
          return {
            action: 'update',
            values: {
              region: source.region,
              value: target.value + source.increment,
            },
          };
        },
      },
    );
    assert.deepEqual(matched, [1n, 2n]);
    assert.equal(table.metadata.snapshots.length, length + 1);
    assert.equal(
      selectSnapshot(table.metadata)['parent-snapshot-id'],
      previous,
    );
    assert.deepEqual(await read(table, { snapshotId: previous }), original);
    assert.deepEqual(await read(table), [
      row(1, 'moved', 11),
      row(3, 'b', 3),
      row(4, 'new', 4),
      ...(formatVersion === 1 ? [row(9, 'a', 9)] : []),
    ]);
    const tasks = await table.planFiles();
    assert.ok(tasks.some((task) => task.file.path === paths.get('b')));
    assert.equal(
      tasks.some((task) => task.file.path === paths.get('a')),
      mode === 'merge-on-read',
    );
    if (formatVersion === 3) {
      const [updated, unchanged, inserted] = await read(table, {
        lineage: true,
      });
      assert.equal(updated._row_id, beforeLineage[0]._row_id);
      assert.equal(
        updated._last_updated_sequence_number,
        selectSnapshot(table.metadata)['sequence-number'],
      );
      assert.deepEqual(
        unchanged,
        beforeLineage.find((row) => row.id === 3n),
      );
      assert.ok(inserted._row_id > unchanged._row_id);
    }
  });
}

test(
  'uses exact nested composite keys and only inserts unmatched sources',
  async (t) => {
    const nested = {
      ...schema,
      fields: [
        ...schema.fields,
        {
          id: 4,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 5, name: 'score', type: 'double', required: false }],
          },
        },
      ],
    };
    const keys = ['id', ['details', 'score']];
    let table = await local(t, { formatVersion: 3 }, nested);
    table = await table.append([
      { ...row(1, 'x', 1), details: { score: -0 } },
      { ...row(1, 'x', 2), details: { score: 0 } },
      { ...row(2, 'x', 3), details: null },
      { ...row(3, 'x', 4), details: { score: NaN } },
    ]);
    const bulk = Array.from({ length: 32 }, (_, i) => ({
      ...row(i + 10, 'skip', 0),
      details: { score: i },
    }));
    table = await table.mergeInto(
      [
        { id: 1, details: { score: -0 }, value: 11 },
        { id: 2, details: { score: null }, value: 33 },
        { id: 3, details: { score: NaN }, value: 44 },
        ...bulk,
      ],
      { keys, whenNotMatched: null },
    );
    const actual = (await read(table)).sort((a, b) => a.value - b.value);
    assert.deepEqual(
      actual.map((row) => row.value),
      [2, 11, 33, 44],
    );
    assert.ok(Object.is(actual[0].details.score, 0));
    assert.ok(Object.is(actual[1].details.score, -0));
    await assert.rejects(
      table.mergeInto([{ id: 1n }], { keys }),
      /Missing merge source key details/,
    );
    await assert.rejects(
      table.mergeInto([{ id: 1 }, { id: 1n }]),
      /MERGE cardinality violation/u,
    );

    table = await table.mergeInto(
      [
        { details: { score: -0 }, value: 12 },
        { details: { score: NaN }, value: 45 },
      ],
      { keys: [['details', 'score']], whenNotMatched: null },
    );
    const single = (await read(table)).sort((a, b) => a.value - b.value);
    assert.deepEqual(
      single.map((row) => row.value),
      [2, 12, 33, 45],
    );
    assert.ok(Object.is(single[0].details.score, 0));
    assert.ok(Object.is(single[1].details.score, -0));
  },
);

test(
  'rewrites every file with a live keyed match and preserves its v3 row IDs',
  async (t) => {
    let table = await local(t, { formatVersion: 3 });
    table = await table.append(
      [
        row(1, 'first', 1),
        row(3, 'first', 3),
        row(1, 'second', 2),
        row(4, 'second', 4),
        row(1, 'deleted', 1),
        row(5, 'deleted', 5),
      ],
      { maxRowsPerFile: 2 },
    );
    const [first, second, deleted] = (await table.planFiles()).map(
      ({ file }) => file.path,
    );
    table = await table.deletePositions([{ path: deleted, position: 0 }]);
    const original = await read(table, { lineage: true });
    const previous = snapshot(table);

    table = await table.mergeInto([{ id: 1, value: 10 }, row(6, 'new', 6)]);
    const paths = new Set(
      (await table.planFiles()).map(({ file }) => file.path),
    );
    assert.deepEqual(
      [paths.has(first), paths.has(second), paths.has(deleted)],
      [false, false, true],
    );
    assert.deepEqual(
      await read(table, { lineage: true, snapshotId: previous }),
      original,
    );
    const after = await read(table, { lineage: true });
    const sequence = selectSnapshot(table.metadata)['sequence-number'];
    for (const old of original) {
      const actual = after.find((row) => row._row_id === old._row_id);
      assert.deepEqual(
        actual,
        old.id === 1n
          ? { ...old, value: 10, _last_updated_sequence_number: sequence }
          : old,
      );
    }
    assert.equal(after.filter((row) => row.id === 1n).length, 2);
    assert.equal(after.find((row) => row.id === 6n)?.value, 6);
  },
);

test(
  'default keyed patches preserve prototype-named fields and snapshot reused source rows',
  async (t) => {
    const shape = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 4, name: '__proto__', type: 'string', required: false },
      ],
    };
    for (const mode of ['copy-on-write', 'merge-on-read']) {
      let table = await local(
        t,
        { formatVersion: 3, properties: { 'write.merge.mode': mode } },
        shape,
      );
      const original = [1, 2].map((id) => ({
        ...row(id, 'old', id),
        ['__proto__']: 'before',
      }));
      table = await table.append(original);
      const previous = snapshot(table);
      const shared = { id: 1n, value: 11, ['__proto__']: 'first' };
      async function* patches() {
        yield shared;
        shared.id = 2n;
        shared.value = 22;
        shared.__proto__ = 'second';
        yield shared;
        shared.value = -1;
      }
      table = await table.mergeInto(patches());
      assert.deepEqual(await read(table), [
        { ...row(1, 'old', 11), ['__proto__']: 'first' },
        { ...row(2, 'old', 22), ['__proto__']: 'second' },
      ]);
      assert.deepEqual(await read(table, { snapshotId: previous }), original);
      await assert.rejects(
        table.mergeInto([{ id: 1n, missing: 123 }]),
        /Unknown merge update column missing/,
      );
      assert.equal(snapshot(await table.refresh()), snapshot(table));
    }
  },
);

test(
  'batched merges and fixed updates record physical positions through pruning and existing deletes',
  async (t) => {
    let table = await local(t, {
      formatVersion: 2,
      properties: {
        'write.merge.mode': 'merge-on-read',
        'write.update.mode': 'merge-on-read',
        'write.parquet.page-row-limit': '4',
        'write.parquet.page-index-enabled': 'true',
      },
    });
    const original = Array.from({ length: 40 }, (_, index) =>
      row(index + 1, 'one file', index + 1),
    );
    table = await table.append(original);
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions([{ path: file.path, position: 8 }]);
    table = await table.deleteEqual(['id'], [{ id: 23n }]);

    table = await table.mergeInto(
      [
        { id: 5n, value: 105 },
        { id: 9n, value: 109 },
        { id: 26n, value: 126 },
      ],
      {
        whenNotMatched: null,
      },
    );
    table = await table.updateWhere(
      { op: 'eq', column: 'id', value: 31n },
      { value: 131 },
    );
    const updated = new Map([
      [5n, 105],
      [26n, 126],
      [31n, 131],
    ]);
    assert.deepEqual(
      await read(table),
      original
        .filter(({ id }) => id !== 9n && id !== 23n)
        .map((item) =>
          updated.has(item.id)
            ? { ...item, value: updated.get(item.id) }
            : item,
        ),
    );

    const target = (await table.planFiles()).find(
      (task) => task.file.path === file.path,
    );
    const positions = new Set();
    for (const { file: deletion } of target.deletes) {
      if (deletion.content !== FileContent.PositionDeletes) {
        continue;
      }
      for (const value of (
        await readPositionDeletes(localFileIO, deletion)
      ).get(file.path)) {
        positions.add(value);
      }
    }
    assert.deepEqual(positions, new Set([4n, 8n, 25n, 30n]));
  },
);

test('applies MERGE cardinality to source rows that match a target', async (t) => {
  const duplicateSource = [row(7, 'first', 7), row(7, 'second', 8)];

  let empty = await local(t);
  empty = await empty.mergeInto(duplicateSource);
  assert.deepEqual(await read(empty), duplicateSource);

  let matched = await local(t);
  matched = await matched.append([row(7, 'existing', 1)]);
  await assert.rejects(
    matched.mergeInto(duplicateSource),
    /MERGE cardinality violation/u,
  );

  const skipped = await matched.mergeInto(duplicateSource, {
    whenMatched: null,
  });
  assert.deepEqual(await read(skipped), [row(7, 'existing', 1)]);

  await assert.rejects(
    matched.mergeInto(duplicateSource, {
      whenMatched: () => ({ action: 'delete' }),
    }),
    /MERGE cardinality violation/u,
  );
  assert.deepEqual(await read(matched), [row(7, 'existing', 1)]);
});

test('checks only target keys for insert-only merges', async (t) => {
  let table = await local(t, {
    properties: {
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    },
  });
  table = await table.append([row(1, 'x'.repeat(200_000), 41)]);
  const [{ file }] = await table.planFiles();
  const bytes = await localFileIO.read(file.path);
  const [{ columns }] = parquetMetadata(bytes).row_groups;
  const region = columns.find(
    (column) => column.meta_data.path_in_schema[0] === 'region',
  ).meta_data;
  const insideRegion = region.data_page_offset + 32_000n;
  assert.ok(
    insideRegion < region.data_page_offset + region.total_compressed_size,
  );
  const io = {
    ...localFileIO,
    read(path, ...args) {
      assert.notEqual(path, file.path, 'unexpected full read of target');
      return localFileIO.read(path, ...args);
    },
    readRange(path, offset, length, ...args) {
      if (path === file.path) {
        assert.ok(
          offset > insideRegion || offset + BigInt(length) <= insideRegion,
          'read target region data',
        );
      }
      return localFileIO.readRange(path, offset, length, ...args);
    },
  };
  const prepared = await prepareMerge(
    io,
    table.metadata,
    table.metadata.location,
    [row(1, 'ignored', 11), row(2, 'new', 20)],
    { whenMatched: null },
  );
  assert.deepEqual(prepared.removed, []);
  assert.equal(prepared.summary.operation, 'append');
  const [
    {
      files: [insert],
    },
  ] = prepared.groups;
  assert.deepEqual(
    await decodeParquet(await localFileIO.read(insert.path), table.schema),
    [row(2, 'new', 20)],
  );
});

for (const size of [40, 400]) {
  test(`sparse MERGE with ${size} keys skips gaps and rewrites only matches`,
    async t => {
    let table = await local(t, {
      formatVersion: 2, properties: { 'write.merge.mode': 'copy-on-write' },
    });
    table = await table.append([row(100, 'gap', 1), row(150, 'gap', 2)]);
    const [{file: gap}] = await table.planFiles();
    table = await table.append([row(1, 'hit', 3), row(2, 'keep', 4)]);
    const hit = (await table.planFiles())
      .find((task) => task.file.path !== gap.path).file;
    const source = Array.from({ length: size }, (_, i) =>
      row(i ? 200 + i : 1, 'new', i),
    );
    const io = {
      ...localFileIO,
      read(path, ...args) {
        assert.notEqual(path, gap.path);
        return localFileIO.read(path, ...args);
      },
      readRange(path, ...args) {
        assert.notEqual(path, gap.path);
        return localFileIO.readRange(path, ...args);
      },
    };
    const prepared = await prepareMerge(
      io,
      table.metadata,
      table.metadata.location,
      source,
      { whenNotMatched: null },
    );
    assert.deepEqual(prepared.removed.map(f => f.path), [hit.path]);
    const [file] = prepared.groups.flatMap(group => group.files);
    assert.deepEqual(
      await decodeParquet(await localFileIO.read(file.path), table.schema),
      [source[0], row(2, 'keep', 4)],
    );
  });
}

test('large MERGE ranges retain later keys inside a gap in either scan direction', async () => {
  for (const type of ['int', 'long']) {
    for (const direction of [1, -1]) {
      const key = n => type === 'long'
        ? 9007199254740993n + BigInt(direction * n)
        : direction * n;
      const values = Array.from({ length: 250 }, (_, i) => key(i));
      values.push(key(1000), key(400), key(950));
      const filter = await candidateFilter([{ column: ['id'], type }], {
        size: values.length,
        *representatives() {
          for (const value of values) {
            yield { values: [value], matchable: true };
          }
        },
      });
      const bound = bindPredicate({
        type: 'struct', 'schema-id': 0,
        fields: [{ id: 1, name: 'id', type, required: true }],
      }, filter);
      for (const id of values) {
        assert.ok(bound.evaluate({ id }));
      }
      assert.equal(bound.evaluate({ id: key(700) }), false);
    }
  }
});
