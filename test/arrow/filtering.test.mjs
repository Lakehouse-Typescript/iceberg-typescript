import {
  scanArrow, scanArrowIPC, scanRestArrow, scanRestArrowIPC,
} from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { tableFromIPC } from 'apache-arrow';
import { LocalTable } from 'iceberg-typescript/table';
import {
  parseIcebergJson,
  RestCatalog,
  stringifyIcebergJson,
} from 'iceberg-typescript';
import { field, local, schema } from './arrow-fixture.mjs';

test(
  'Arrow scans changing integer ranges across sorted pages with small batches and limits',
  async (t) => {
    const fields = [
      field(1, 'id', 'int', true),
      field(2, 'score', 'int', true),
    ];
    const created = await local(t, fields, {
      'write.parquet.page-row-limit': '3600',
      'parquet.enable.dictionary': 'false',
    });
    const rows = Array.from({ length: 8_600 }, (_, index) => ({
      id: index - 2400,
      score: index * -17,
    }));
    const table = await created.append(rows);
    const batchSize = 613;
    for (const [lower, upper, limit] of [
      [1400, 2800],
      [-1800, 4100],
      [2150, 4300, 620],
      [1400, 2800],
    ]) {
      const where = {
        op: 'and',
        predicates: [
          { op: 'gte', column: 'id', value: lower },
          { op: 'lt', column: 'id', value: upper },
        ],
      };
      const expected = rows
        .filter(({ id }) => id >= lower && id < upper)
        .slice(0, limit ?? rows.length);
      const batches = await Array.fromAsync(
        scanArrow(table, { columns: ['score'], where, batchSize, limit }),
      );
      assert.deepEqual(
        batches.map((batch) => batch.numRows),
        Array.from(
          { length: Math.ceil(expected.length / batchSize) },
          (_, index) =>
            Math.min(batchSize, expected.length - index * batchSize),
        ),
      );
      assert.deepEqual(
        batches.flatMap((batch) => Array.from(batch.getChild('score'))),
        expected.map((row) => row.score),
      );
      batches[0].getChild('score').data[0].values.fill(0);
    }
  },
);

test(
  'Arrow retains nullable UTF-8 and integers across pages after position deletes',
  async (t) => {
    for (const formatVersion of [2, 3]) {
      const dir = await mkdtemp(join(tmpdir(), 'iceberg-arrow-deletes-'));
      t.after(() => rm(dir, { recursive: true, force: true }));
      const fields = [
        field(1, 'id', 'int', true),
        field(2, 'label', 'string'),
        field(3, 'score', 'int'),
      ];
      const created = await LocalTable.create(dir, schema(fields), {
        formatVersion,
        properties: {
          'write.parquet.page-row-limit': '83',
          'write.delete.format.default': 'parquet',
        },
      });
      const labels = [null, '', 'λ🌍', '한글', 'Iceberg', ' café'];
      const rows = Array.from({ length: 1_200 }, (_, id) => ({
        id,
        label: labels[id % labels.length],
        score: id % 7 ? id - 600 : null,
      }));
      const appended = await created.append(rows);
      const [{ file }] = await appended.planFiles();
      const deleted = new Set([
        ...Array.from({ length: 137 }, (_, id) => id),
        139,
        254,
        255,
        498,
        581,
        1_197,
        1_199,
      ]);
      const table = await appended.deletePositions(
        [...deleted].map((id) => ({ path: file.path, position: BigInt(id) })),
      );
      const expected = rows.filter(({ id }) => !deleted.has(id));
      for (const batchSize of [127, 257, 2_048]) {
        const batches = await Array.fromAsync(scanArrow(table, { batchSize }));
        assert.deepEqual(
          batches.map((batch) => batch.numRows),
          Array.from(
            { length: Math.ceil(expected.length / batchSize) },
            (_, index) =>
              Math.min(batchSize, expected.length - index * batchSize),
          ),
        );
        for (const name of ['id', 'label', 'score']) {
          assert.deepEqual(
            batches.flatMap((batch) => Array.from(batch.getChild(name))),
            expected.map((row) => row[name]),
          );
        }
        batches[0].getChild('id').data[0].values[0] = -1;
        batches[0].getChild('label').data[0].values.fill(0);
      }
      const ipc = await tableFromIPC(scanArrowIPC(table, { batchSize: 127 }));
      assert.deepEqual(
        Array.from(ipc.getChild('id')),
        expected.map((row) => row.id),
      );
      assert.deepEqual(
        Array.from(ipc.getChild('label')),
        expected.map((row) => row.label),
      );
      assert.deepEqual(
        Array.from(ipc.getChild('score')),
        expected.map((row) => row.score),
      );
    }
  },
);

test(
  'gathers Parquet string matches with nulls, position deletes, limits, and reordered columns',
  async (t) => {
    const columns = [
      field(1, 'id', 'int', true),
      field(2, 'label', 'string'),
      field(3, 'payload', 'string'),
    ];
    for (const dictionary of [true, false]) {
      let table = await local(t, columns, {
        'write.parquet.page-row-limit': '128',
        'parquet.enable.dictionary': String(dictionary),
      });
      const rows = Array.from({ length: 1_500 }, (_, id) => ({
        id,
        label: (() => {
          if (id % 17 === 0) {
            return '🌲';
          }
          if (id % 33 === 0) {
            return '';
          }
          if (id % 7 === 0) {
            return null;
          }
          return 'other';
        })(),
        payload: id % 11 === 0 ? null : `value-${id % 6}`,
      }));
      table = await table.append(rows);
      const [{ file }] = await table.planFiles();
      const deleted = new Set([0, 128, 136, 264, 510, 1_496]);
      table = await table.deletePositions(
        [...deleted].map((position) => ({ path: file.path, position })),
      );
      for (const where of [
        { op: 'eq', column: 'label', value: '🌲' },
        { op: 'in', column: 'label', values: ['🌲', ''] },
        { op: 'in', column: 'label', values: ['🌲', '', 'other'] },
      ]) {
        const members = new Set(where.values ?? [where.value]);
        const matched = rows.filter(
          (row) => members.has(row.label) && !deleted.has(row.id),
        );
        const options = {
          where,
          columns: ['payload', 'id'],
          batchSize: 19,
          limit: 39,
        };
        for (const limit of [39, undefined]) {
          const batches = await Array.fromAsync(
            scanArrow(table, { ...options, limit }),
          );
          for (const name of options.columns) {
            assert.deepEqual(
              batches.flatMap((batch) => [...batch.getChild(name)]),
              (limit === undefined ? matched : matched.slice(0, limit)).map(
                (row) => row[name],
              ),
            );
          }
        }
        assert.equal(await table.countRows({ where }), BigInt(matched.length));
      }
    }
  },
);

test(
  'Arrow scans preserve historical schema and empty projections and apply Parquet filters and deletes',
  async (t) => {
    let table = await local(t, [
      field(1, 'id', 'long', true),
      field(2, 'old', 'string'),
    ]);
    const [empty] = await Array.fromAsync(scanArrow(table));
    assert.deepEqual(
      empty.schema.fields.map((field) => field.name),
      ['id', 'old'],
    );
    assert.equal(empty.numRows, 0);
    const emptyIPC = await tableFromIPC(
      scanArrowIPC(table, { columns: ['old'] }),
    );
    assert.deepEqual(
      emptyIPC.schema.fields.map((field) => field.name),
      ['old'],
    );
    assert.equal(emptyIPC.numRows, 0);
    table = await table.append(
      [
        { id: 1n, old: 'one' },
        { id: 2n, old: 'two' },
        { id: 3n, old: 'three' },
      ],
      { format: 'parquet' },
    );
    const before = table.metadata['current-snapshot-id'];
    const [task] = await table.planFiles();
    table = await table.deletePositions([
      { path: task.file.path, position: 1n },
    ]);
    table = await table.updateSchema(
      schema([field(1, 'id', 'long', true), field(2, 'label', 'string')]),
    );
    const [historical] = await Array.fromAsync(
      scanArrow(table, { snapshotId: before, columns: ['old'] }),
    );
    assert.deepEqual(Array.from(historical.getChildAt(0)), [
      'one',
      'two',
      'three',
    ]);
    const [filtered] = await Array.fromAsync(
      scanArrow(table, {
        columns: ['label'],
        where: { op: 'gt', column: 'id', value: 1n },
      }),
    );
    assert.deepEqual(Array.from(filtered.getChildAt(0)), ['three']);
    const [unprojected] = await Array.fromAsync(
      scanArrow(table, { columns: [] }),
    );
    assert.equal(unprojected.numRows, 2);
    assert.equal(unprojected.numCols, 0);
    const unprojectedIPC = await tableFromIPC(
      scanArrowIPC(table, { columns: [] }),
    );
    assert.equal(unprojectedIPC.numRows, 2);
  },
);

test(
  'REST Arrow scans honor client and server planning, row restrictions, and masks',
  async (t) => {
    let table = await local(t, [
      field(1, 'id', 'long', true),
      field(2, 'label', 'string'),
    ]);
    table = await table.append(
      [
        { id: 1n, label: 'visible' },
        { id: 2n, label: 'hidden' },
      ],
      { format: 'parquet' },
    );
    const [task] = await table.planFiles();
    const { file, specId } = task;
    const identifier = { namespace: ['sales'], name: 'events' };
    const path = '/v1/namespaces/sales/tables/events';
    const json = (body) => new Response(stringifyIcebergJson(body));
    let plans = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return json({
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          });
        }
        if (url.pathname === path) {
          return json({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
            'read-restrictions': {
              'required-row-filter': {
                type: 'eq',
                left: { type: 'reference', id: 1 },
                right: { type: 'literal', value: 1 },
              },
              'required-column-projections': [
                { 'field-id': 2, action: 'mask-to-fixed-value' },
              ],
            },
          });
        }
        assert.equal(url.pathname, path + '/plan');
        const plan = parseIcebergJson(request.body);
        assert.equal(plan.select, undefined);
        assert.equal(plan.filter, undefined);
        plans++;
        return json({
          status: 'completed',
          'file-scan-tasks': [
            {
              'data-file': {
                'file-path': file.path,
                'file-format': 'parquet',
                'record-count': file.recordCount,
                'file-size-in-bytes': file.fileSize,
                'spec-id': specId,
                partition: [],
                content: 'data',
              },
            },
          ],
        });
      },
    });
    for (const planning of ['client', 'server']) {
      const options = {
        columns: ['label'],
        planning,
        where: { op: 'eq', column: 'label', value: 'XXXXXXXX' },
      };
      const [batch] = await Array.fromAsync(
        scanRestArrow(catalog, identifier, options),
      );
      const ipc = await tableFromIPC(
        scanRestArrowIPC(catalog, identifier, options),
      );
      assert.deepEqual(
        [batch, ipc].map((result) => Array.from(result.getChild('label'))),
        [['XXXXXXXX'], ['XXXXXXXX']],
      );
    }
    assert.equal(plans, 2);
  },
);
