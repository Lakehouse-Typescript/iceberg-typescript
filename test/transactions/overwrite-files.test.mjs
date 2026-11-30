import assert from 'node:assert/strict';
import { access, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  CommitConflictError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import {
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'region', required: false, type: 'string' },
  ],
};
const partition = {
  'source-id': 2,
  'field-id': 1000,
  name: 'part',
  transform: 'identity',
};
const partitionSpec = { 'spec-id': 0, fields: [partition] };
const row = (id, region) => ({ id: BigInt(id), region });
const eq = (column, value) => ({ op: 'eq', column, value });
const read = async (table, options) =>
  (await Array.fromAsync(table.scan(options))).sort((a, b) =>
    Number(a.id - b.id),
  );

async function fixture(t, options = {}, input = schema) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-overwrite-files-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const table = await LocalTable.create(join(root, 'table'), input, options);
  const incoming = async (table, rows, metrics = true) => {
    const path = join(root, 'prewritten-' + rows[0].id + '.avro');
    await writeFile(path, encodeRows(input, rows));
    return table.describeDataFile(path, { metrics });
  };
  return { table, incoming };
}

for (const version of [1, 2, 3]) {
  test(
    'overwrites whole files by filter with one v' + version + ' snapshot',
    async (t) => {
      const { table, incoming } = await fixture(t, {
        formatVersion: version,
        partitionSpec,
      });
      let start = await table.append(
        [row(1, 'west'), row(2, 'west'), row(3, 'east')],
        { format: 'avro' },
      );
      if (version > 1) {
        const west = (await start.planFiles()).find(
          (task) => task.file.partition.part === 'west',
        );
        start = await start.deletePositions([
          { path: west.file.path, position: 1 },
        ]);
      }
      const previous = selectSnapshot(start.metadata);
      const addition = await incoming(start, [row(7, 'west')], false);
      const expectedSnapshotId = previous['snapshot-id'];
      const next = await start.overwriteFiles(
        eq('region', 'west'),
        [addition],
        { validateAddedFiles: true, expectedSnapshotId },
      );
      const current = selectSnapshot(next.metadata);
      assert.equal(
        next.metadata.snapshots.length,
        start.metadata.snapshots.length + 1,
      );
      assert.equal(current['parent-snapshot-id'], expectedSnapshotId);
      assert.equal(current.summary.operation, 'overwrite');
      assert.equal(current.summary['deleted-data-files'], '1');
      assert.equal(current.summary['added-data-files'], '1');
      if (version > 1) {
        assert.equal(current.summary['removed-delete-files'], '1');
      }
      if (version === 3) {
        assert.equal(current.summary['removed-dvs'], '1');
      }
      assert.deepEqual(await read(next), [row(3, 'east'), row(7, 'west')]);
      await access(new URL(addition.path));

      const deleted = await next.overwriteFiles(eq('region', 'west'), []);
      assert.equal(
        selectSnapshot(deleted.metadata).summary.operation,
        'delete',
      );
      assert.deepEqual(await read(deleted), [row(3, 'east')]);
      assert.equal(
        await deleted.overwriteFiles(eq('region', 'west'), []),
        deleted,
      );
    },
  );
}

test(
  'rejects mixed or unproven old files and validates added descriptors on request',
  async (t) => {
    const { table, incoming } = await fixture(t, { formatVersion: 2 });
    const start = await table.append([row(1, 'west'), row(2, null)], {
      format: 'avro',
    });
    const metadataFiles = () =>
      readdir(join(start.directory, 'metadata')).then((paths) => paths.sort());
    const before = await metadataFiles();
    await assert.rejects(
      start.overwriteFiles(eq('id', 1n), []),
      /all rows in data file/,
    );
    await assert.rejects(
      start.overwriteFiles(
        { op: 'neq', column: 'region', value: 'west' },
        [],
      ),
      /all rows in data file/,
    );
    const added = await incoming(start, [row(6, 'outside')], false);
    await assert.rejects(
      start.overwriteFiles(eq('id', 5n), [added]),
      /all rows in added data file/,
    );
    await assert.rejects(
      start.overwriteFiles(eq('id', 5n), [added], { validateAddedFiles: true }),
      /all rows in added data file/,
    );
    await assert.rejects(
      start.overwriteFiles(eq('id', 5n), [{ ...added, recordCount: -1 }], {
        validateAddedFiles: false,
      }),
      /record count/,
    );
    assert.deepEqual(await metadataFiles(), before);
    await access(new URL(added.path));
    const replacement = await incoming(start, [row(3, 'new')]);
    const complete = await start.overwriteFiles(
      { op: 'lt', column: 'id', value: 4n },
      [replacement],
      { validateAddedFiles: true },
    );
    assert.deepEqual(await read(complete), [row(3, 'new')]);
    const next = await complete.overwriteFiles(eq('id', 5n), [added], {
      validateAddedFiles: false,
    });
    assert.equal(selectSnapshot(next.metadata).summary.operation, 'append');
    assert.deepEqual(await read(next), [row(3, 'new'), row(6, 'outside')]);
    await assert.rejects(
      next.overwriteFiles(eq('id', 6n), []),
      /all rows in data file/,
    );
  },
);

test(
  'proves whole day partitions without file metrics and rejects a filter within a day',
  async (t) => {
    const input = {
      ...schema,
      fields: [
        schema.fields[0],
        { id: 3, name: 'created_at', type: 'timestamp', required: false },
      ],
    };
    const spec = {
      'spec-id': 0,
      fields: [{ ...partition, 'source-id': 3, name: 'day', transform: 'day' }],
    };
    const { table, incoming } = await fixture(
      t,
      { formatVersion: 2, partitionSpec: spec },
      input,
    );
    const dayRow = (id, hour) => ({
      id: BigInt(id),
      created_at: '1970-01-01T' + hour + ':00:00',
    });
    const prior = await incoming(
      table,
      [dayRow(1, '01'), dayRow(2, '23')],
      false,
    );
    const addition = await incoming(table, [dayRow(3, '09')], false);
    const start = await table.appendFiles([prior]);
    const withinDay = {
      op: 'gte',
      column: 'created_at',
      value: '1970-01-01T12:00:00',
    };
    await assert.rejects(
      start.overwriteFiles(withinDay, []),
      /all rows in data file/,
    );
    const entireDay = {
      op: 'and',
      predicates: [
        { op: 'gte', column: 'created_at', value: '1969-12-31T00:00:00' },
        { op: 'lt', column: 'created_at', value: '1970-01-02T00:00:00' },
      ],
    };
    const next = await start.overwriteFiles(entireDay, [addition]);
    assert.deepEqual(await read(next, { columns: ['id'] }), [{ id: 3n }]);
  },
);

test(
  'keeps the file overwrite on its named branch and fails stale commits without consuming files',
  async (t) => {
    const { table, incoming } = await fixture(t, {
      formatVersion: 3,
      partitionSpec,
    });
    let start = await table.append([row(1, 'west')], { format: 'avro' });
    const snapshot = selectSnapshot(start.metadata);
    start = await start.setRef('review', snapshot['snapshot-id'], 'branch');
    const added = await incoming(start, [row(5, 'west')]);
    let calls = 0;
    await assert.rejects(
      start.overwriteFiles(eq('region', 'west'), [added], {
        branch: 'review',
        async onProgress(progress) {
          if (progress.phase === 'commit') {
            calls++;
            await start.append([row(2, 'west')], {
              branch: 'review',
              retries: 0,
              format: 'avro',
            });
          }
        },
      }),
      CommitConflictError,
    );
    assert.equal(calls, 1);
    await access(new URL(added.path));
    const concurrent = await start.refresh();
    assert.deepEqual(await read(concurrent, { ref: 'review' }), [
      row(1, 'west'),
      row(2, 'west'),
    ]);
    await assert.rejects(
      concurrent.overwriteFiles(eq('region', 'west'), [added], {
        branch: 'review',
        expectedSnapshotId: snapshot['snapshot-id'],
      }),
      CommitConflictError,
    );
    const replaced = await concurrent.overwriteFiles(
      eq('region', 'west'),
      [added],
      { branch: 'review' },
    );
    assert.deepEqual(await read(replaced), [row(1, 'west')]);
    assert.deepEqual(await read(replaced, { ref: 'review' }), [row(5, 'west')]);
  },
);

test(
  'REST file overwrite sends one guarded snapshot commit from direct and staged calls',
  async (t) => {
    const { table, incoming } = await fixture(t, {
      formatVersion: 2,
      partitionSpec,
    });
    const start = await table.append([row(1, 'west'), row(2, 'east')], {
      format: 'avro',
    });
    const id = { namespace: ['test'], name: 'overwrite' };
    const state = structuredClone(start.metadata);
    const response = () =>
      new Response(
        stringifyIcebergJson({
          metadata: state,
          'metadata-location': start.metadataLocation,
        }),
      );
    let reject = false;
    let attempts = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return Response.json({});
        }
        assert.equal(url.pathname, '/v1/namespaces/test/tables/overwrite');
        if (request.method === 'GET') {
          return response();
        }
        assert.equal(request.method, 'POST');
        const { requirements, updates } = parseIcebergJson(request.body);
        const head = requirements.find(
          (requirement) => requirement.type === 'assert-ref-snapshot-id',
        );
        assert.equal(head.ref, 'main');
        assert.equal(BigInt(head['snapshot-id']), state['current-snapshot-id']);
        assert.ok(
          requirements.some(
            (requirement) => requirement.type === 'assert-current-schema-id',
          ),
        );
        assert.ok(
          requirements.some(
            (requirement) => requirement.type === 'assert-default-spec-id',
          ),
        );
        assert.deepEqual(
          updates.map((update) => update.action),
          ['add-snapshot', 'set-snapshot-ref'],
        );
        const { snapshot } = updates[0];
        assert.equal(
          BigInt(snapshot['parent-snapshot-id']),
          state['current-snapshot-id'],
        );
        attempts++;
        if (reject) {
          return Response.json(
            {
              error: {
                message: 'Competing writer',
                type: 'CommitFailedException',
                code: 409,
              },
            },
            { status: 409 },
          );
        }
        state.snapshots.push(snapshot);
        state['current-snapshot-id'] = BigInt(snapshot['snapshot-id']);
        state['last-sequence-number'] = BigInt(snapshot['sequence-number']);
        state.refs.main['snapshot-id'] = state['current-snapshot-id'];
        state['snapshot-log'].push({
          'snapshot-id': state['current-snapshot-id'],
          'timestamp-ms': snapshot['timestamp-ms'],
        });
        return response();
      },
    });

    const addition = await incoming(start, [row(5, 'west')]);
    const metadataFiles = () =>
      readdir(join(start.directory, 'metadata')).then((paths) => paths.sort());
    const before = await metadataFiles();
    reject = true;
    await assert.rejects(
      catalog.overwriteFiles(id, eq('region', 'west'), [addition], {
        retries: 0,
      }),
      /Competing writer/,
    );
    assert.deepEqual(await metadataFiles(), before);
    await access(new URL(addition.path));
    reject = false;
    await catalog.overwriteFiles(id, eq('region', 'west'), [addition], {
      validateAddedFiles: true,
    });
    assert.equal(attempts, 2);
    assert.deepEqual(await read(await catalog.openTable(id)), [
      row(2, 'east'),
      row(5, 'west'),
    ]);
    await catalog.transaction(id, async (tx) => {
      await tx.overwriteFiles(eq('region', 'east'), []);
      assert.deepEqual(await read(tx.table), [row(5, 'west')]);
    });
    assert.equal(attempts, 3);
    assert.equal(state.snapshots.at(-1).summary.operation, 'delete');
    assert.deepEqual(await read(await catalog.openTable(id)), [row(5, 'west')]);
  },
);

for (const formatVersion of [2, 3, 4]) {
  for (const staged of [false, true]) {
    const mode = staged ? 'transaction' : 'direct commit';
    test(`commits the first REST overwrite in v${formatVersion} via ${mode}`,
      async (t) => {
        const { table, incoming } = await fixture(t, {
          formatVersion,
          partitionSpec,
        });
        const id = { namespace: ['test'], name: 'empty' };
        const state = structuredClone(table.metadata);
        const added = await incoming(table, [row(1, 'west')]);
        const where = eq('region', 'west');
        let commits = 0;
        const catalog = await RestCatalog.connect('http://catalog.invalid', {
          allowLocalFileIO: true,
          async fetch(url, request) {
            if (url.pathname === '/v1/config') {
              return Response.json({});
            }
            if (request.method === 'POST') {
              const { requirements, updates } = parseIcebergJson(request.body);
              assert.deepEqual(
                requirements.find(
                  ({ type }) => type === 'assert-ref-snapshot-id',
                ),
                {
                  type: 'assert-ref-snapshot-id',
                  ref: 'main',
                  'snapshot-id': null,
                },
              );
              const { snapshot } = updates.find(
                ({ action }) => action === 'add-snapshot',
              );
              const ref = updates.find(
                ({ action }) => action === 'set-snapshot-ref',
              );
              assert.equal(snapshot['parent-snapshot-id'], undefined);
              assert.equal(ref['snapshot-id'], snapshot['snapshot-id']);
              state.snapshots.push(snapshot);
              state['current-snapshot-id'] = ref['snapshot-id'];
              state['last-sequence-number'] = snapshot['sequence-number'];
              state.refs.main = {
                type: 'branch', 'snapshot-id': ref['snapshot-id'],
              };
              state['snapshot-log'].push({
                'snapshot-id': ref['snapshot-id'],
                'timestamp-ms': snapshot['timestamp-ms'],
              });
              if (snapshot['first-row-id'] !== undefined) {
                state['next-row-id'] =
                  BigInt(snapshot['first-row-id']) +
                    BigInt(snapshot['added-rows']);
              }
              commits++;
            }
            return new Response(stringifyIcebergJson({
              metadata: state,
              'metadata-location': table.metadataLocation,
            }));
          },
        });
        await catalog.overwriteFiles(id, where, []);
        assert.equal(commits, 0);
        const settings = { expectedSnapshotId: null };
        if (staged) {
          await catalog.transaction(id, async (tx) => {
            await tx.overwriteFiles(where, [added], settings);
            assert.deepEqual(await read(tx.table), [row(1, 'west')]);
          });
        } else {
          await catalog.overwriteFiles(id, where, [added], settings);
        }
        assert.equal(commits, 1);
        assert.deepEqual(
          await read(await catalog.openTable(id)), [row(1, 'west')],
        );
      },
    );
  }
}
