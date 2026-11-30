import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { CommitConflictError } from '../../dist/entrypoints/table.js';
import {
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { local, read, row, snapshot } from './merge-fixture.mjs';

test(
  'supports branch-scoped merge clauses and reads staged changes in a transaction',
  async (t) => {
    let table = await local(t);
    table = await table.append([row(1, 'old', 1), row(2, 'old', 2)]);
    table = await table.setRef('audit', snapshot(table));
    const base = table;
    const aborted = new Error('abort after staged merge');
    await assert.rejects(
      base.transaction(async (tx) => {
        await tx.table.mergeInto([{ id: 1, value: 10 }, row(3, 'new', 3)], {
          branch: 'audit',
          whenNotMatchedBySource: () => ({ action: 'delete' }),
        });
        assert.deepEqual(await read(tx.table, { ref: 'audit' }), [
          row(1, 'old', 10),
          row(3, 'new', 3),
        ]);
        throw aborted;
      }),
      (error) => error === aborted,
    );
    assert.deepEqual(await read(await base.refresh(), { ref: 'audit' }), [
      row(1, 'old', 1),
      row(2, 'old', 2),
    ]);

    await base.append([row(3, 'other', 3)]);
    const rebased = await base.mergeInto([{ id: 1, value: 100 }]);
    assert.deepEqual(await read(rebased), [
      row(1, 'old', 100),
      row(2, 'old', 2),
      row(3, 'other', 3),
    ]);
    const concurrent = await rebased.append([row(1, 'new', 4)]);
    const list = await readdir(join(base.directory, 'data'));
    await assert.rejects(
      rebased.mergeInto([{ id: 1, value: 200 }]),
      CommitConflictError,
    );
    assert.deepEqual(await readdir(join(base.directory, 'data')), list);
    assert.deepEqual(
      await read(await rebased.refresh()), await read(concurrent),
    );
  },
);

test(
  'cleans staged files when a merge action fails and skips empty changes',
  async (t) => {
    let table = await local(t, {
      formatVersion: 3,
      properties: { 'write.merge.mode': 'merge-on-read' },
    });
    table = await table.append([row(1, 'a', 1), row(2, 'b', 2)]);
    const list = await readdir(join(table.directory, 'data'));
    const failed = new Error('failed merge callback');
    let calls = 0;
    await assert.rejects(
      table.mergeInto([{ id: 1n }, { id: 2n }], {
        maxRowsPerFile: 1,
        whenMatched() {
          if (++calls === 2) {
            throw failed;
          }
          return { action: 'update', values: { value: 10 } };
        },
      }),
      (error) => error === failed,
    );
    assert.deepEqual(await readdir(join(table.directory, 'data')), list);
    assert.equal(snapshot(await table.refresh()), snapshot(table));
    assert.equal(
      await table.mergeInto([{ id: 1n }], { whenMatched: null }),
      table,
    );
    const empty = await table.mergeInto([], {
      whenNotMatchedBySource: () => ({ action: 'delete' }),
    });
    assert.deepEqual(await read(empty), []);
    assert.equal(selectSnapshot(empty.metadata).summary.operation, 'delete');
  },
);

test(
  'REST merge publishes one snapshot and supports staged transactions',
  async (t) => {
    let localTable = await local(t, { formatVersion: 2 });
    localTable = await localTable.append([row(1, 'a', 1), row(2, 'b', 2)]);
    const id = { namespace: ['db'], name: 'data' };
    const path = '/v1/namespaces/db/tables/data';
    const state = structuredClone(localTable.metadata);
    const response = () =>
      new Response(
        stringifyIcebergJson({
          metadata: state,
          'metadata-location': localTable.metadataLocation,
        }),
      );
    let commits = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return Response.json({});
        }
        assert.equal(url.pathname, path);
        if (request.method === 'GET') {
          return response();
        }
        assert.equal(request.method, 'POST');
        commits++;
        const { requirements, updates } = parseIcebergJson(request.body);
        const head = requirements.find(
          (requirement) => requirement.type === 'assert-ref-snapshot-id',
        );
        assert.equal(BigInt(head['snapshot-id']), state['current-snapshot-id']);
        assert.deepEqual(
          updates.map((update) => update.action),
          ['add-snapshot', 'set-snapshot-ref'],
        );
        const { snapshot } = updates[0];
        assert.equal(
          BigInt(snapshot['parent-snapshot-id']),
          state['current-snapshot-id'],
        );
        state.snapshots.push(snapshot);
        state['current-snapshot-id'] = BigInt(snapshot['snapshot-id']);
        state['last-sequence-number'] = BigInt(snapshot['sequence-number']);
        state.refs.main = {
          ...state.refs.main,
          'snapshot-id': state['current-snapshot-id'],
        };
        return response();
      },
    });
    await catalog.mergeInto(id, [{ id: 1, value: 10 }, row(3, 'c', 3)]);
    assert.equal(commits, 1);
    assert.deepEqual(await read(await catalog.openTable(id)), [
      row(1, 'a', 10),
      row(2, 'b', 2),
      row(3, 'c', 3),
    ]);
    await catalog.transaction(id, async (tx) => {
      await tx.mergeInto([{ id: 2n }], {
        whenMatched: () => ({ action: 'delete' }),
        whenNotMatched: null,
      });
      assert.deepEqual(await read(tx.table), [row(1, 'a', 10), row(3, 'c', 3)]);
    });
    assert.equal(commits, 2);
    assert.deepEqual(await read(await catalog.openTable(id)), [
      row(1, 'a', 10),
      row(3, 'c', 3),
    ]);
  },
);
