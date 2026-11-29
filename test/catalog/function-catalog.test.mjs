import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { CommitConflictError } from '../../dist/entrypoints/table.js';
import {
  RestCatalog,
  RestCatalogError,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { SQLiteCatalog } from '../../dist/entrypoints/sql.js';
import {
  functionSql,
  functionVersion,
} from '../../dist/entrypoints/catalog-metadata.js';
import {
  document,
  representation,
  signature,
  utc,
} from './function-fixture.mjs';

test(
  'SQLite publishes function metadata with independent names and optimistic commits',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-function-'));
    const settings = { warehouse: join(root, 'warehouse') };
    const database = join(root, 'catalog.db');
    const first = await SQLiteCatalog.open(database, settings);
    const second = await SQLiteCatalog.open(database, settings);
    t.after(async () => {
      first.close();
      second.close();
      await rm(root, { recursive: true, force: true });
    });
    const id = { namespace: ['functions_only'], name: 'score' };
    const body = (sql) => ({ representations: [representation('spark', sql)] });
    const definition = {
      parameters: [{ name: 'x', type: 'int' }],
      returnType: 'int',
      ...body('x + 1'),
    };
    await assert.rejects(
      first.loadFunction(id),
      /No such SQLite catalog function/,
    );
    const original = await first.createFunction(id, [definition]);
    assert.deepEqual(second.listNamespaces(), [id.namespace]);
    assert.deepEqual(second.listFunctions(id.namespace), [id]);
    assert.deepEqual(await second.listTables(id.namespace), []);
    assert.throws(
      () => first.dropNamespace(id.namespace),
      /namespace is not empty/,
    );
    await assert.rejects(
      first.createFunction(id, [definition]),
      CommitConflictError,
    );
    const options = { expectedMetadataLocation: original.metadataLocation };
    const attempts = await Promise.allSettled([
      first.replaceFunction(id, ['int'], body('x + 2'), options),
      second.replaceFunction(id, ['int'], body('x + 3'), options),
    ]);
    assert.equal(
      attempts.filter((result) => result.status === 'fulfilled').length,
      1,
    );
    assert.ok(
      attempts.find((result) => result.status === 'rejected').reason instanceof
        CommitConflictError,
    );
    const picked = await first.loadFunction(id);
    const rolled = await second.rollbackFunction(id, ['int'], 1, {
      expectedMetadataLocation: picked.metadataLocation,
    });
    assert.equal(
      functionSql((await first.loadFunction(id)).metadata, 'int', 'spark').sql,
      'x + 1',
    );
    assert.equal(
      rolled.metadata['function-uuid'],
      original.metadata['function-uuid'],
    );
    assert.equal(rolled.metadata['definition-log'].length, 3);
  },
);

test(
  'REST lists catalog object identifiers and loads all overloads with optional metadata locations',
  async () => {
    const namespace = ['tax audit', 'europe'];
    const name = 'annual score/λ';
    const path = '/base/v1/tenant/namespaces/tax%20audit%1Feurope/functions';
    const id = { namespace, name };
    const body = document();
    const options = [];
    const loadSignals = [];
    const respond = (value, status = 200) =>
      new Response(stringifyIcebergJson(value), { status });
    let listingType = 'normal';
    let includeLocation = true;
    const catalog = await RestCatalog.connect('https://catalog.invalid/base', {
      token: 'function-token',
      async fetch(url, request) {
        assert.equal(request.method, 'GET');
        assert.equal(
          request.headers.get('authorization'),
          'Bearer function-token',
        );
        if (url.pathname === '/base/v1/config') {
          return respond({
            defaults: { prefix: 'tenant', 'rest-page-size': '2' },
          });
        }
        if (url.pathname === path) {
          const token = url.searchParams.get('pageToken');
          options.push([token, url.searchParams.get('pageSize')]);
          if (listingType === 'malformed') {
            return respond({ identifiers: [{ namespace, name }] });
          }
          if (listingType === 'empty') {
            return respond({ identifiers: [] });
          }
          if (token === '') {
            return respond({
              identifiers: [[...namespace, name]],
              'next-page-token': 'next ++/ token',
            });
          }
          if (token === 'next ++/ token') {
            return respond({ 'next-page-token': 'end' });
          }
          assert.equal(token, 'end');
          return respond({
            identifiers: [[...namespace, 'second']],
            'next-page-token': null,
          });
        }
        if (url.pathname === path + '/annual%20score%2F%CE%BB') {
          loadSignals.push(request.signal);
          return respond({
            metadata: body,
            ...(includeLocation && {
              'metadata-location': 's3://warehouse/function.metadata.json',
            }),
          });
        }
        assert.equal(url.pathname, path + '/missing');
        return respond(
          {
            error: {
              type: 'NoSuchFunctionException',
              message: 'missing function',
              code: 404,
            },
          },
          404,
        );
      },
    });

    assert.deepEqual(await Array.fromAsync(catalog.listFunctions(namespace)), [
      id,
      { namespace, name: 'second' },
    ]);
    assert.deepEqual(options, [
      ['', '2'],
      ['next ++/ token', '2'],
      ['end', '2'],
    ]);
    listingType = 'empty';
    assert.deepEqual(
      await Array.fromAsync(catalog.listFunctions(namespace, 1)),
      [],
    );
    assert.deepEqual(options.at(-1), ['', '1']);
    listingType = 'malformed';
    await assert.rejects(
      Array.fromAsync(catalog.listFunctions(namespace)),
      /Expected array for function identifier/,
    );

    const loaded = await catalog.loadFunction(id);
    assert.equal(
      loaded.metadataLocation,
      's3://warehouse/function.metadata.json',
    );
    assert.deepEqual(
      loaded.metadata.definitions.map((item) => item['definition-id']),
      ['int', signature],
    );
    assert.equal(
      functionVersion(loaded.metadata, 'int', { versionId: 1 })['timestamp-ms'],
      utc,
    );
    includeLocation = false;
    assert.equal(
      Object.hasOwn(await catalog.loadFunction(id), 'metadataLocation'),
      false,
    );
    assert.ok(loadSignals.every((signal) => signal instanceof AbortSignal));
    await assert.rejects(
      catalog.loadFunction({ namespace, name: 'missing' }),
      (error) => error instanceof RestCatalogError && error.status === 404,
    );
  },
);
