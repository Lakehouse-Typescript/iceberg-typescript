import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  createMetadata,
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';

const identifier = { namespace: ['ns'], name: 'restricted' };
const path = '/v1/namespaces/ns/tables/restricted';
const response = (body) => new Response(stringifyIcebergJson(body));
const field = (id, name, type, required = false) => ({
  id,
  name,
  type,
  required,
});
const schema = {
  'schema-id': 0,
  type: 'struct',
  fields: [
    field(1, 'tenant', 'string', true),
    field(2, 'contact', 'string'),
    field(3, 'label', 'string'),
    field(4, 'card', 'string'),
    field(5, 'date', 'date'),
    field(6, 'updated', 'timestamptz_ns'),
    field(7, 'number', 'long'),
    field(8, 'key', 'string'),
    field(9, 'secret', 'string'),
    field(10, 'info', {
      type: 'struct',
      fields: [
        field(11, 'messages', {
          type: 'list',
          'element-id': 12,
          'element-required': false,
          element: 'string',
        }),
        field(13, 'extras', {
          type: 'map',
          'key-id': 14,
          key: 'string',
          'value-id': 15,
          'value-required': false,
          value: 'int',
        }),
      ],
    }),
    field(16, 'fixed', {
      type: 'struct',
      fields: [
        field(17, 'decimal', 'decimal(9, 2)'),
        field(18, 'flag', 'boolean'),
        field(19, 'variant', 'variant'),
        field(20, 'uuid', 'uuid'),
        field(21, 'binary', 'fixed[3]'),
      ],
    }),
  ],
};
const action = (id, name) => ({ 'field-id': id, action: name });
const restrictions = {
  'required-row-filter': {
    type: 'eq',
    left: { type: 'reference', id: 1 },
    right: { type: 'literal', value: 'blue' },
  },
  'required-column-projections': [
    action(1, 'mask-to-fixed-value'),
    action(2, 'mask-alphanum'),
    action(3, 'show-first-4'),
    action(4, 'show-last-4'),
    action(5, 'truncate-to-year'),
    action(6, 'truncate-to-month'),
    action(7, 'sha-256-global'),
    action(8, 'sha-256-query-local'),
    action(9, 'replace-with-null'),
    action(12, 'mask-to-fixed-value'),
    action(15, 'replace-with-null'),
    action(16, 'mask-to-fixed-value'),
  ],
};

test(
  'REST scan applies row rules before masking and keeps raw values out of filters and results',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-read-restrictions-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    const row = {
      tenant: 'blue',
      contact: 'é+5—9@a.z',
      label: '🚀AB4-card',
      card: '4111-🍦BA8',
      date: '1968-06-30',
      updated: '2024-07-01T01:02:03.000000040+02:00',
      number: 0x0102030405060708n,
      key: 'same-value',
      secret: 'not for output',
      info: { messages: ['words', null], extras: new Map([['x', 4]]) },
      fixed: null,
    };
    table = await table.append([row, row], { format: 'avro' });
    table = await table.append([{ ...row, tenant: 'red', contact: 'blocked' }]);
    const files = (await table.planFiles()).map(({ file, specId }) => ({
      'data-file': {
        'file-path': file.path,
        'file-format': file.format.toLowerCase(),
        'record-count': file.recordCount,
        'file-size-in-bytes': file.fileSize,
        'spec-id': specId,
        partition: [],
        content: 'data',
      },
    }));
    let activeRules = restrictions;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, options) {
        if (url.pathname === '/v1/config') {
          return response({
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          });
        }
        if (url.pathname === path) {
          return response({
            metadata: table.metadata,
            'metadata-location': table.metadataLocation,
            'read-restrictions': activeRules,
          });
        }
        assert.equal(url.pathname, path + '/plan');
        assert.equal(options.method, 'POST');
        const body = parseIcebergJson(options.body);
        assert.equal(body.filter, undefined);
        assert.equal(body.select, undefined);
        return response({ status: 'completed', 'file-scan-tasks': files });
      },
    });
    const loaded = await catalog.loadTable(identifier);
    assert.equal(loaded.metadataLocation, table.metadataLocation);
    assert.deepEqual(
      await Array.fromAsync(loaded.scan({
        planning: 'server',
        columns: ['secret'],
      })),
      [{ secret: null }, { secret: null }],
    );
    await assert.rejects(catalog.openTable(identifier), /read restrictions/);
    await assert.rejects(
      Array.fromAsync(loaded.scanMetadata('snapshots')),
      /read restrictions/,
    );
    await assert.rejects(
      catalog.planTableScan(identifier),
      /read restrictions/,
    );
    const startOfMonth =
      BigInt(Date.parse('2024-06-01T00:00:00Z')) * 1_000_000n;
    const startOfYear = Date.parse('1968-01-01T00:00:00Z') / 86400000;
    const integerHash = createHash('sha256')
      .update(Buffer.from('0807060504030201', 'hex'))
      .digest()
      .readBigInt64LE(0);
    let previousSaltedHash;
    for (const planning of ['client', 'server']) {
      const result = await Array.fromAsync(
        catalog.scan(identifier, { planning }),
      );
      assert.equal(result.length, 2);
      assert.deepEqual(result[0], result[1]);
      assert.match(result[0].key, /^[a-f0-9]{64}$/);
      assert.notEqual(result[0].key, previousSaltedHash);
      previousSaltedHash = result[0].key;
      assert.deepEqual(result[0], {
        tenant: 'XXXXXXXX',
        contact: 'xxnxn@x.x',
        label: '🚀AB4-xxxx',
        card: 'nnnn-🍦BA8',
        date: startOfYear,
        updated: startOfMonth,
        number: integerHash,
        key: previousSaltedHash,
        secret: null,
        info: {
          messages: ['XXXXXXXX', 'XXXXXXXX'],
          extras: new Map([['x', null]]),
        },
        fixed: {
          decimal: '0.00',
          flag: false,
          variant: {
            metadata: Uint8Array.of(1, 0, 0),
            value: Uint8Array.of(2, 0, 0),
          },
          uuid: '00000000-0000-0000-0000-000000000000',
          binary: new Uint8Array(3),
        },
      });
      let seen = 0;
      const visible = await Array.fromAsync(
        catalog.scan(identifier, {
          planning,
          columns: ['contact'],
          where: { op: 'eq', column: 'tenant', value: 'XXXXXXXX' },
          filter: (candidate) => {
            seen++;
            assert.equal(candidate.tenant, 'XXXXXXXX');
            assert.equal(candidate.secret, null);
            assert.equal(candidate.contact, 'xxnxn@x.x');
            return true;
          },
        }),
      );
      assert.equal(seen, 2);
      assert.deepEqual(visible, [
        { contact: 'xxnxn@x.x' },
        { contact: 'xxnxn@x.x' },
      ]);
      assert.equal(await catalog.countRows(identifier, { planning }), 2n);
      assert.equal(
        await catalog.countRows(identifier, {
          planning,
          where: { op: 'eq', column: 'tenant', value: 'XXXXXXXX' },
          filter: (candidate) => candidate.secret === null,
        }),
        2n,
      );
      assert.equal(
        await catalog.countRows(identifier, {
          planning,
          where: { op: 'eq', column: 'tenant', value: 'blue' },
        }),
        0n,
      );
      assert.deepEqual(
        await Array.fromAsync(
          catalog.scanColumns(identifier, {
            planning,
            batchSize: 2,
            columns: ['contact', 'secret'],
            where: { op: 'eq', column: 'tenant', value: 'XXXXXXXX' },
          }),
        ),
        [
          {
            rowCount: 2,
            columns: {
              contact: ['xxnxn@x.x', 'xxnxn@x.x'],
              secret: [null, null],
            },
          },
        ],
      );
      assert.deepEqual(
        await Array.fromAsync(
          catalog.scanRowBatches(identifier, {
            planning,
            batchSize: 1,
            columns: ['contact', 'secret'],
            where: { op: 'eq', column: 'tenant', value: 'XXXXXXXX' },
          }),
        ),
        [
          [{ contact: 'xxnxn@x.x', secret: null }],
          [{ contact: 'xxnxn@x.x', secret: null }],
        ],
      );
      const abort = new AbortController();
      await assert.rejects(
        catalog
          .scanColumns(identifier, {
            planning,
            signal: abort.signal,
            filter() {
              abort.abort();
              return true;
            },
          })
          .next(),
        { name: 'AbortError' },
      );
      assert.deepEqual(
        await Array.fromAsync(
          catalog.scan(identifier, {
            planning,
            columns: ['contact'],
            where: { op: 'eq', column: 'tenant', value: 'blue' },
          }),
        ),
        [],
      );
    }
    activeRules = {
      'required-column-projections': [],
      'required-row-filter': true,
    };
    assert.equal(
      (await Array.fromAsync((await catalog.openTable(identifier)).scan()))
        .length,
      3,
    );
    assert.equal(await loaded.countRows(), 3n);
  },
);

test(
  'REST scans reject unsupported or invalid restrictions before planning, including for empty tables',
  async () => {
    const metadata = createMetadata('memory://table/restricted', schema, {
      formatVersion: 3,
    });
    let activeRules;
    let planCalls = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      async fetch(url) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        if (url.pathname === path) {
          return response({ metadata, 'read-restrictions': activeRules });
        }
        planCalls++;
        throw new Error('Accessed planning before verifying restrictions');
      },
      fileIO() {
        throw new Error('Opened storage before verifying restrictions');
      },
    });
    for (const [rules, message] of [
      [
        { 'required-column-projections': [action(2, 'later-mask')] },
        /Unsupported read restriction action/,
      ],
      [
        {
          'required-column-projections': [
            action(2, 'show-first-4'),
            action(2, 'show-last-4'),
          ],
        },
        /duplicate restricted field ID/,
      ],
      [
        { 'required-column-projections': [action(14, 'mask-alphanum')] },
        /cannot mask a map key/,
      ],
      [
        {
          'required-column-projections': [
            action(10, 'replace-with-null'),
            action(12, 'mask-alphanum'),
          ],
        },
        /field and its descendant/,
      ],
      [
        { 'required-column-projections': [action(1, 'replace-with-null')] },
        /required field/,
      ],
      [
        { 'required-column-projections': [action(1, 'truncate-to-month')] },
        /incompatible with string/,
      ],
      [
        {
          'required-row-filter': { type: 'eq', term: 'tenant', value: 'blue' },
        },
        /must use field IDs/,
      ],
      [
        {
          'required-row-filter': {
            type: 'is-null',
            child: { type: 'apply', function: 'external', arguments: [] },
          },
        },
        /Unsupported scan residual term/,
      ],
    ]) {
      activeRules = rules;
      await assert.rejects(
        Array.fromAsync(
          catalog.scan(identifier, { planning: 'server', columns: [] }),
        ),
        (error) =>
          /Cannot apply server-defined read restrictions/.test(error.message) &&
          message.test(error.cause.message),
      );
    }
    assert.equal(planCalls, 0);
  },
);

test('local and REST scans apply explicitly resolved catalog functions', async (
  t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-scan-functions-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const schema = {
    'schema-id': 0,
    type: 'struct',
    fields: [field(1, 'score', 'int', true)],
  };
  const initial = await LocalTable.create(dir, schema, { formatVersion: 3 });
  const table = await initial.append([{ score: 1 }, { score: 2 }]);
  const reference = {
    catalog: 'published',
    identifier: ['functions', 'double'],
  };
  const expression = {
    type: 'apply',
    function: reference,
    arguments: [{ type: 'reference', id: 1 }],
  };
  const where = {
    op: 'eq',
    left: expression,
    right: { type: 'literal', value: 4 },
  };
  const functions = (ref, types) => {
    assert.deepEqual(ref, reference);
    assert.deepEqual(types, ['int']);
    return { type: 'int', evaluate: (value) => value * 2 };
  };
  await assert.rejects(
    Array.fromAsync(table.scan({ where })),
    /Unsupported Iceberg function/,
  );
  assert.deepEqual(await Array.fromAsync(table.scan({ where, functions })), [
    { score: 2 },
  ]);
  assert.equal(await table.countRows({ where, functions }), 1n);
  assert.deepEqual(
    await Array.fromAsync(table.scanAppends({ where, functions })),
    [{ score: 2 }],
  );
  const remote = {
    type: 'eq',
    left: expression,
    right: { type: 'literal', value: 4 },
  };
  const [{ file, specId }] = await table.planFiles();
  let restriction = false;
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, options) {
      if (url.pathname === '/v1/config') {
        return response({
          endpoints: [
            'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
          ],
        });
      }
      if (url.pathname === path) {
        return response({
          metadata: table.metadata,
          ...(restriction && {
            'read-restrictions': { 'required-row-filter': remote },
          }),
        });
      }
      assert.equal(url.pathname, path + '/plan');
      assert.equal(parseIcebergJson(options.body).filter, undefined);
      return response({
        status: 'completed',
        'file-scan-tasks': [
          {
            'data-file': {
              'file-path': file.path,
              'file-format': file.format,
              'file-size-in-bytes': file.fileSize,
              'record-count': file.recordCount,
              'spec-id': specId,
              partition: [],
              content: 'data',
            },
            'residual-filter': remote,
          },
        ],
      });
    },
  });
  await assert.rejects(
    Array.fromAsync(catalog.scan(identifier, { planning: 'server' })),
    /requires an Iceberg built-in/,
  );
  assert.deepEqual(
    await Array.fromAsync(
      catalog.scan(identifier, { planning: 'server', where, functions }),
    ),
    [{ score: 2 }],
  );
  restriction = true;
  await assert.rejects(
    Array.fromAsync(catalog.scan(identifier, { planning: 'client' })),
    /Cannot apply server-defined/,
  );
  assert.deepEqual(
    await Array.fromAsync(
      catalog.scan(identifier, { planning: 'client', functions }),
    ),
    [{ score: 2 }],
  );
});
