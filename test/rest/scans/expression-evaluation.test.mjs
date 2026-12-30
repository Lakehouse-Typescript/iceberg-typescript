import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import {
  RestCatalog,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import { bindPredicate } from '../../../dist/predicate/index.js';
import { parseRestPredicate } from '../../../dist/catalog/rest/expressions.js';
import {
  apply,
  call,
  eq,
  literal,
  ref,
  schema,
} from '../expressions-fixture.mjs';

test(
  'binds all Iceberg built-in value expressions and applies two-valued comparisons',
  () => {
    const check = (expression, row) =>
      bindPredicate(
        schema,
        parseRestPredicate(schema, expression, true),
      ).evaluate(row);
    const row = {
      id: 34n,
      tenant: '🍵雪山',
      details: { time: -1n, width: 2 },
      score: NaN,
    };
    const cases = [
      [eq(apply('year', ref(4)), -1), true],
      [eq(apply('month', ref(4)), -1), true],
      [eq(apply('day', ref(4)), literal('1969-12-31', 'date')), true],
      [{ type: 'lt', left: apply('day', ref(4)), right: ref(4) }, true],
      [eq(apply('hour', ref(4)), -1), true],
      [eq(apply('bucket', 97, ref(1)), 25), true],
      [eq(apply('truncate', ref(5), ref(2)), '🍵雪'), true],
      [
        eq(apply('identity', ref(5)), apply('identity', literal(2n, 'long'))),
        true,
      ],
      [{ type: 'lt', left: ref(5), right: 2.5 }, true],
      [
        eq(
          apply('if_else', false, apply('truncate', ref(5), ref(2)), 'other'),
          'other',
        ),
        true,
      ],
      [
        eq(apply('if_else', false, apply('bucket', ref(5), ref(1)), 9), 9),
        true,
      ],
      [
        {
          type: 'in',
          child: apply('year', ref(4)),
          values: { type: 'literals', 'data-type': 'int', values: [-1, 0] },
        },
        true,
      ],
      [{ type: 'is-nan', child: apply('identity', ref(6)) }, true],
      [
        {
          type: 'starts-with',
          left: apply('truncate', 2, ref(2)),
          right: '🍵',
        },
        true,
      ],
      [{ type: 'lt', left: apply('identity', ref(6)), right: Infinity }, false],
      [{ type: 'gt', left: apply('identity', ref(6)), right: 1 }, false],
      [{ type: 'lt-eq', left: apply('identity', ref(6)), right: ref(6) }, true],
      [{ type: 'eq', left: apply('identity', ref(6)), right: 1 }, false],
    ];
    for (const [expression, expected] of cases) {
      assert.equal(check(expression, row), expected, expression.type);
    }
    for (const type of ['lt', 'lt-eq', 'gt', 'gt-eq', 'eq', 'not-eq']) {
      const empty = { ...row, details: null };
      assert.equal(
        check({ type, left: apply('month', ref(4)), right: 0 }, empty),
        type === 'not-eq',
      );
      assert.equal(
        check(
          { type, left: apply('month', ref(4)), right: apply('hour', ref(4)) },
          empty,
        ),
        ['eq', 'lt-eq', 'gt-eq'].includes(type),
      );
    }
    assert.equal(
      check({ type: 'not-nan', child: ref(6) }, { ...row, score: null }),
      true,
    );
    assert.throws(
      () => check(eq(apply('month', ref(4)), null), row),
      /null or NaN literal/,
    );
    assert.throws(
      () => check(eq(apply('identity', ref(6)), literal('NaN', 'double')), row),
      /null or NaN literal/,
    );
    const membership = {
      type: 'in',
      child: ref(6),
      values: {
        type: 'literals',
        'data-type': 'double',
        values: [-0, ...Array.from({ length: 12 }, (_, index) => index + 1)],
      },
    };
    for (const [score, expected] of [
      [NaN, false],
      [null, false],
      [-0, true],
      [0, false],
      [12, true],
      [13, false],
    ]) {
      assert.equal(check(membership, { ...row, score }), expected);
      assert.equal(
        check({ type: 'not', child: membership }, { ...row, score }),
        !expected,
      );
    }
  },
);

test(
  'REST and local scans evaluate nested predicates with projected fields and masked values',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-expressions-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    table = await table.append([
      { id: 1n, tenant: 'blue-one', details: { time: -1n, width: 2 } },
      { id: 2n, tenant: 'red', details: { time: -1n, width: 1 } },
      { id: 3n, tenant: 'blue-two', details: null },
      { id: 4n, tenant: 'blue-three', details: { time: 0n, width: 2 } },
      { id: 5n, tenant: 'blue-four', details: { time: -1n, width: 2 } },
    ]);
    const restriction = {
      type: 'lt',
      left: apply(
        'if_else',
        eq(apply('truncate', 2, ref(2)), 'bl'),
        apply('month', ref(4)),
        1,
      ),
      right: 0,
    };
    const tasks = (await table.planFiles()).map(({ file, specId }) => ({
      'data-file': {
        'file-path': file.path,
        'file-format': file.format.toLowerCase(),
        'record-count': file.recordCount,
        'file-size-in-bytes': file.fileSize,
        'spec-id': specId,
        partition: [],
        content: 'data',
      },
      'residual-filter': { type: 'lt', left: apply('hour', ref(4)), right: 0 },
    }));
    const identifier = { namespace: ['test'], name: 'expressions' };
    const path = '/v1/namespaces/test/tables/expressions';
    const response = (body) => new Response(stringifyIcebergJson(body));
    let rules = {
      'required-column-projections': [
        { 'field-id': 2, action: 'mask-to-fixed-value' },
      ],
      'required-row-filter': restriction,
    };
    let expectedFilter;
    let planCalls = 0;
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      async fetch(url, request) {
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
            'read-restrictions': rules,
          });
        }
        assert.equal(url.pathname, path + '/plan');
        assert.equal(request.method, 'POST');
        assert.deepEqual(parseIcebergJson(request.body).filter, expectedFilter);
        planCalls++;
        return response({ status: 'completed', 'file-scan-tasks': tasks });
      },
    });
    const options = {
      columns: ['id'],
      where: {
        op: 'eq',
        left: call('truncate', literal(2), ref(2)),
        right: literal('XX'),
      },
    };
    for (const planning of ['client', 'server']) {
      assert.deepEqual(
        await Array.fromAsync(
          catalog.scan(identifier, { ...options, planning }),
        ),
        [{ id: 1n }, { id: 5n }],
      );
      assert.deepEqual(
        await Array.fromAsync(
          catalog.scanColumns(identifier, { ...options, planning }),
        ),
        [{ rowCount: 2, columns: { id: [1n, 5n] } }],
      );
    }
    rules = undefined;
    const where = {
      ...options.where,
      left: call('truncate', ref(5), { type: 'reference', name: 'tenant' }),
      right: literal('bl'),
    };
    expectedFilter = eq(
      apply('truncate', ref(5), { type: 'reference', name: 'tenant' }),
      'bl',
    );
    assert.deepEqual(
      await Array.fromAsync(table.scan({ columns: ['id'], where })),
      [{ id: 1n }, { id: 4n }, { id: 5n }],
    );
    const current = {
      columns: ['id'],
      where,
      planning: 'server',
      predicateEncoding: 'current',
    };
    assert.deepEqual(await Array.fromAsync(catalog.scan(identifier, current)), [
      { id: 1n },
      { id: 5n },
    ]);
    assert.deepEqual(
      await Array.fromAsync(catalog.scanColumns(identifier, current)),
      [{ rowCount: 2, columns: { id: [1n, 5n] } }],
    );
    expectedFilter = undefined;
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scan(identifier, {
          columns: ['id'],
          where,
          planning: 'server',
          predicateEncoding: 'legacy',
        }),
      ),
      [{ id: 1n }, { id: 5n }],
    );
    for (const [expression, cause] of [
      [eq(apply('truncate', 0, ref(2)), 'bl'), /width must be positive/],
      [
        eq(
          apply('identity', { type: 'reference', name: 'tenant' }),
          'blue-one',
        ),
        /must use field IDs/,
      ],
      [
        eq(
          {
            type: 'apply',
            function: { catalog: 'user_functions', identifier: ['identity'] },
            arguments: [ref(2)],
          },
          'blue-one',
        ),
        /Unsupported scan residual term/,
      ],
      [
        eq(
          apply(
            'if_else',
            eq({ type: 'reference', name: 'tenant' }, 'blue-one'),
            0,
            1,
          ),
          0,
        ),
        /must use field IDs/,
      ],
      [
        eq(ref(1), apply('identity', { type: 'reference', name: 'id' })),
        /must use field IDs/,
      ],
      [
        eq(ref(1), { type: 'literal', value: 1, 'data-type': 'integer' }),
        /Unknown Iceberg primitive integer/,
      ],
      [
        {
          type: 'in',
          child: ref(1),
          values: { type: 'literals', values: [1], 'data-type': 'integer' },
        },
        /Unknown Iceberg primitive integer/,
      ],
    ]) {
      rules = { 'required-row-filter': expression };
      await assert.rejects(
        Array.fromAsync(catalog.scan(identifier, { planning: 'server' })),
        (error) => cause.test(error.cause?.message),
      );
    }
    assert.equal(planCalls, 5);
  },
);
