import { scanRestArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { execFile, spawn } from 'node:child_process';
import { promisify } from 'node:util';
import { randomUUID } from 'node:crypto';
import { access, mkdtemp, rm, utimes, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { parquetMetadata } from '../test/parquet/parquet-fixtures.mjs';
import { encodeAvro } from '../dist/avro/index.js';
import { CommitConflictError, LocalTable } from 'iceberg-typescript/table';
import { FileContent } from 'iceberg-typescript/manifests';
import {
  RestCatalog,
  RestCatalogError,
  RestCommitUnknownError,
  parseIcebergJson,
  stringifyIcebergJson,
} from 'iceberg-typescript';
import { decodeAvro, encodeRows } from 'iceberg-typescript/avro';
import { localFileIO } from 'iceberg-typescript/storage';
import {
  parseViewMetadata,
  viewSql,
  viewVersion,
} from 'iceberg-typescript/catalog-metadata';
import { selectSnapshot } from 'iceberg-typescript/metadata';
import { lineageFields } from '../dist/metadata/index.js';
import {
  snapshotUpdates,
  stageSnapshot,
} from '../dist/catalog/rest/transaction/stage-snapshot.js';
import { loadSnapshotManifests } from
  '../dist/manifests/snapshot-manifests.js';
import { positionSchema } from '../dist/scan/deletes.js';
import {
  appendSummary,
  defaultPartitionSpec,
  writeDataFiles,
} from '../dist/write/index.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../test/encryption/encryption-fixture.mjs';

const fixture = process.env.ICEBERG_REST_FIXTURE_JAR;
const requireNativeLineage = process.env.ICEBERG_REST_NATIVE_LINEAGE === '1';
const requireStockLineage = process.env.ICEBERG_REST_NATIVE_LINEAGE === '0';
const java = process.env.JAVA_HOME
  ? join(process.env.JAVA_HOME, 'bin/java')
  : 'java';

test(
  'TypeScript catalog lifecycle against the Apache Iceberg REST fixture',
  { skip: !fixture },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-rest-reference-'));
    const reservation = createServer().listen(0, '127.0.0.1');
    await once(reservation, 'listening');
    const port = reservation.address().port;
    await new Promise((resolve) => reservation.close(resolve));
    const endpoint = `http://127.0.0.1:${port}`;
    const server = spawn(
      java,
      ['-Dorg.slf4j.simpleLogger.defaultLogLevel=warn', '-jar', fixture],
      {
        env: {
          ...process.env,
          CATALOG_REST_PORT: String(port),
          CATALOG_WAREHOUSE: pathToFileURL(join(dir, 'warehouse')).href,
          CATALOG_URI: 'jdbc:sqlite:' + join(dir, 'catalog.db'),
        },
        stdio: ['ignore', 'ignore', 'pipe'],
      },
    );
    let stderr = '';
    let startError;
    server.on('error', (error) => {
      startError = error;
    });
    server.stderr.setEncoding('utf8');
    server.stderr.on('data', (chunk) => {
      stderr += chunk;
    });
    const close = once(server, 'close').catch(() => []);
    t.after(async () => {
      server.kill();
      await close;
      await rm(dir, { force: true, recursive: true });
    });
    const start = Date.now();
    for (;;) {
      if (
        startError ||
        server.exitCode !== null ||
        Date.now() - start > 15_000
      ) {
        throw new Error('Java catalog failed to start\n' + stderr, {
          cause: startError,
        });
      }
      if (
        await fetch(endpoint + '/v1/config')
          .then((response) => response.ok)
          .catch(() => false)
      ) {
        break;
      }
      await delay(100);
    }

    const connect = (options = {}) =>
      RestCatalog.connect(endpoint, { allowLocalFileIO: true, ...options });
    const catalog = await connect();
    const namespace = ['test'];
    const id = { namespace, name: 'events' };
    assert.equal(await catalog.namespaceExists(namespace), false);
    await catalog.createNamespace(namespace, {
      owner: 'local',
      temporary: 'yes',
      unchanged: 'value',
    });
    assert.equal(await catalog.namespaceExists(namespace), true);
    assert.deepEqual(
      await catalog.updateNamespaceProperties(namespace, {
        updates: { owner: 'updated' },
        removals: ['temporary', 'absent'],
      }),
      { updated: ['owner'], removed: ['temporary'], missing: ['absent'] },
    );
    await assert.rejects(
      catalog.updateNamespaceProperties(namespace, {
        updates: { owner: 'conflict' },
        removals: ['owner'],
      }),
      (error) => error instanceof RestCatalogError && error.status === 422,
    );
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    await t.test('CLI writes and rolls back a Java REST table', async () => {
      const executable = fileURLToPath(
        new URL('../dist/cli.js', import.meta.url),
      );
      const execute = promisify(execFile);
      const target = 'test.cli_events';
      const run = async (...args) => {
        const { stdout } = await execute(process.execPath, [
          executable, '--rest', endpoint, '--allow-local-io', '--json', ...args,
        ]);
        return JSON.parse(stdout);
      };
      const definition = join(dir, 'cli-schema.json');
      const rows = join(dir, 'cli-rows.json');
      await writeFile(definition, JSON.stringify(schema));
      await run(
        'create', target, '--input', definition, '--format-version', '2',
      );
      try {
        await writeFile(rows, '[{"id":9007199254740993}]');
        const first = await run('append', target, '--input', rows);
        await writeFile(rows, '[{"id":2}]');
        await run('append', target, '--input', rows);
        assert.equal(await run('count', target), '2');
        await run('rollback', target, first.currentSnapshotId);
        assert.deepEqual(await run('scan', target), [
          { id: '9007199254740993' },
        ]);
      } finally {
        await run('drop-table', target, '--yes');
      }
    });
    await t.test('scans v3 lineage with Java REST and data-file access only',
      async (subtest) => {
        const target = { namespace, name: 'server_only_v3_lineage' };
        const path = '/tables/' + target.name;
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '3' },
        });
        subtest.after(() => catalog.dropTable(target));
        await catalog.append(target, [{ id: 1n }], { format: 'avro' });
        await catalog.append(target, [{ id: 2n }], { format: 'parquet' });
        const table = await catalog.openTable(target);
        const tasks = await table.planFiles();
        const sequences = new Map(tasks.map(({ file, dataSequenceNumber }) =>
          [file.path, dataSequenceNumber],
        ));
        const dataLocations = new Set(sequences.keys());
        let includeSequence = false;
        let dataReads = 0;
        const scanner = await connect({
          fileIO: () => ({
            async read(location) {
              assert.ok(dataLocations.has(location), location);
              dataReads++;
              return localFileIO.read(location);
            },
          }),
          async fetch(url, request) {
            const response = await fetch(url, request);
            const load =
              request.method === 'GET' && url.pathname.endsWith(path);
            const plan = request.method === 'POST' &&
              url.pathname.endsWith(path + '/plan');
            if (!response.ok || (!load && !plan)) {
              return response;
            }
            const payload = parseIcebergJson(await response.clone().text());
            if (load) {
              payload.config = {
                ...payload.config, 'scan-planning-mode': 'server',
              };
            } else {
              assert.equal(payload.status, 'completed');
              assert.equal(payload['file-scan-tasks'].length, 2);
              for (const task of payload['file-scan-tasks']) {
                const file = task['data-file'];
                assert.notEqual(file['first-row-id'], undefined);
                const sequence = sequences.get(file['file-path']);
                assert.equal(typeof sequence, 'bigint');
                const planned = file['data-sequence-number'];
                if (requireStockLineage) {
                  assert.equal(planned, undefined);
                }
                if (requireNativeLineage || planned !== undefined) {
                  assert.notEqual(planned, undefined);
                  assert.equal(BigInt(planned), sequence);
                } else if (includeSequence) {
                  task['data-sequence-number'] = sequence;
                }
              }
              if (!includeSequence) {
                return response;
              }
            }
            return new Response(stringifyIcebergJson(payload), {
              status: response.status,
              headers: { 'content-type': 'application/json' },
            });
          },
        });
        const scan = () =>
          Array.fromAsync(scanner.scan(target, { lineage: true }));
        if (requireStockLineage) {
          await assert.rejects(scan(), /omitted the data sequence number/);
          includeSequence = true;
          dataReads = 0;
        }
        let actual;
        try {
          actual = await scan();
        } catch (error) {
          if (requireNativeLineage) {
            throw error;
          }
          assert.match(error.message, /omitted the data sequence number/);
          includeSequence = true;
          dataReads = 0;
          actual = await scan();
        }
        assert.deepEqual(actual.sort((a, b) => Number(a.id - b.id)), [
          { id: 1n, _row_id: 0n, _last_updated_sequence_number: 1n },
          { id: 2n, _row_id: 1n, _last_updated_sequence_number: 2n },
        ]);
        assert.ok(dataReads >= 2);
      });
    const properties = await catalog.loadNamespace(namespace);
    assert.equal(properties.owner, 'updated');
    assert.equal(properties.unchanged, 'value');
    assert.equal(properties.temporary, undefined);
    await t.test(
      'uses OAuth client credentials and token exchange with the Java endpoint',
      async () => {
        const path = '/v1/oauth/tokens';
        const variants = [
          {
            options: {
              properties: {
                credential: 'fixture-client:fixture-secret',
                'oauth2-server-uri': endpoint + path,
              },
            },
            token: 'client-credentials-token:sub=fixture-client',
            expected: {
              grant_type: 'client_credentials',
              client_id: 'fixture-client',
              client_secret: 'fixture-secret',
              scope: 'catalog',
            },
          },
          {
            options: {
              oauth2: {
                tokenUrl: 'v1/oauth/tokens',
                grantType: 'token_exchange',
                subjectToken: 'fixture-subject',
                actorToken: 'fixture-actor',
              },
            },
            token: 'token-exchange-token:sub=fixture-subject,act=fixture-actor',
            expected: {
              grant_type: 'urn:ietf:params:oauth:grant-type:token-exchange',
              subject_token: 'fixture-subject',
              subject_token_type:
                'urn:ietf:params:oauth:token-type:access_token',
              actor_token: 'fixture-actor',
              actor_token_type: 'urn:ietf:params:oauth:token-type:access_token',
              requested_token_type:
                'urn:ietf:params:oauth:token-type:access_token',
            },
          },
        ];
        for (const { options, token, expected } of variants) {
          const forms = [];
          const authenticated = await connect({
            ...options,
            async fetch(url, request) {
              if (url.pathname === path) {
                forms.push(
                  Object.fromEntries(new URLSearchParams(request.body)),
                );
                assert.equal(request.headers.get('authorization'), null);
              } else {
                assert.equal(
                  request.headers.get('authorization'),
                  'Bearer ' + token,
                );
              }
              return fetch(url, request);
            },
          });
          assert.equal(
            (await authenticated.loadNamespace(namespace)).owner,
            'updated',
          );
          assert.equal(await authenticated.namespaceExists(namespace), true);
          assert.deepEqual(forms, [expected]);
          assert.equal(authenticated.properties.credential, undefined);
        }
      },
    );
    await t.test(
      'paginates namespaces, tables, and views on the Java catalog',
      async () => {
        const target = ['pagination'];
        await catalog.createNamespace(target);
        for (const name of ['first', 'second']) {
          await catalog.createTable(
            { namespace: target, name: 'table_' + name },
            schema,
          );
          await catalog.createView(
            { namespace: target, name: 'view_' + name },
            {
              schema,
              representations: [
                { type: 'sql', dialect: 'spark', sql: 'SELECT 1 AS id' },
              ],
            },
          );
        }
        const requests = [];
        const paged = await connect({
          properties: { 'rest-page-size': '1' },
          async fetch(url, request) {
            const response = await fetch(url, request);
            if (response.ok && url.pathname.startsWith('/v1/namespaces')) {
              const body = await response.clone().json();
              requests.push({
                path: url.pathname,
                token: url.searchParams.get('pageToken'),
                size: url.searchParams.get('pageSize'),
                next: body['next-page-token'] ?? null,
                count: (body.namespaces ?? body.identifiers).length,
              });
            }
            return response;
          },
        });
        assert.deepEqual(
          (await paged.listNamespaces()).sort(),
          [target, namespace],
        );
        assert.deepEqual(
          (await paged.listTables(target))
            .map((item) => item.name)
            .sort(),
          ['table_first', 'table_second'],
        );
        assert.deepEqual(
          (await paged.listViews(target))
            .map((item) => item.name)
            .sort(),
          ['view_first', 'view_second'],
        );
        for (const path of [
          '/v1/namespaces',
          '/v1/namespaces/pagination/tables',
          '/v1/namespaces/pagination/views',
        ]) {
          const pages = requests.filter((request) => request.path === path);
          assert.equal(pages.length, 2);
          assert.deepEqual(
            pages.map(({ size, count }) => [size, count]),
            [
              ['1', 1],
              ['1', 1],
            ],
          );
          assert.equal(pages[0].token, '');
          assert.equal(typeof pages[0].next, 'string');
          assert.equal(pages[1].token, pages[0].next);
          assert.equal(pages[1].next, null);
        }
        for (const name of ['first', 'second']) {
          await catalog.dropView({ namespace: target, name: 'view_' + name });
          await catalog.dropTable({ namespace: target, name: 'table_' + name });
        }
        await catalog.dropNamespace(target);
      },
    );

    await t.test(
      'revalidates ETags when the Java server provides them',
      async (subtest) => {
        const target = { namespace, name: 'conditional_load' };
        const initial = await catalog.createTable(target, schema, {
          properties: { 'format-version': '3' },
        });
        subtest.after(() => catalog.dropTable(target));
        if (initial.etag === undefined) {
          subtest.skip('The Java REST fixture does not return ETag headers');
          return;
        }
        assert.ok(initial.etag);
        assert.equal(
          (await catalog.loadTableMetadata(target)).etag, initial.etag,
        );
        assert.equal(
          await catalog.loadTableMetadataIfChanged(target, initial.etag),
          undefined,
        );
        const first = await catalog.append(target, [{ id: 1n }]);
        assert.ok(first.etag);
        const changed = await catalog.loadTableMetadataIfChanged(
          target, initial.etag,
        );
        assert.equal(changed.etag, first.etag);
        assert.equal(changed.metadataLocation, first.metadataLocation);
        assert.equal(
          await catalog.loadTableMetadataIfChanged(target, first.etag),
          undefined,
        );
        const loaded = await catalog.loadTable(target);
        const second = await catalog.append(target, [{ id: 2n }]);
        assert.deepEqual(await Array.fromAsync(loaded.scan()), [{ id: 1n }]);
        assert.equal(await (await loaded.refresh()).countRows(), 2n);
        const full = await catalog.loadTableMetadata(target);
        assert.equal(full.etag, second.etag);
        assert.equal(full.metadata.snapshots.length, 2);
        const refs = await catalog.loadTableMetadata(target, {
          snapshots: 'refs',
        });
        assert.ok(refs.etag);
        assert.notEqual(refs.etag, full.etag);
        assert.equal(refs.metadata.snapshots.length, 1);
        assert.equal(
          refs.metadata['current-snapshot-id'],
          full.metadata['current-snapshot-id'],
        );
        assert.equal(
          await catalog.loadTableMetadataIfChanged(target, refs.etag, {
            snapshots: 'refs',
          }),
          undefined,
        );
        assert.equal(
          (await catalog.loadTableMetadataIfChanged(target, refs.etag)).metadata
            .snapshots.length,
          2,
        );
        assert.deepEqual(
          await Array.fromAsync(
            (await catalog.openTable(target)).scan({
              snapshotId: first.metadata['current-snapshot-id'],
            }),
          ),
          [{ id: 1n }],
        );
      },
    );

    await t.test(
      'commits with table-scoped authorization across REST write paths',
      async () => {
        const target = { namespace, name: 'scoped_writes' };
        const path = '/v1/namespaces/test/tables/scoped_writes';
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '3' },
        });
        const writes = [];
        const scoped = await connect({
          token: 'catalog-token',
          async fetch(url, options) {
            const token = options.headers.get('authorization');
            if (url.pathname !== path) {
              return fetch(url, options);
            }
            if (options.method === 'POST') {
              if (token !== 'Bearer table-token') {
                return Response.json(
                  {
                    error: {
                      type: 'ForbiddenException',
                      message: 'Table token required',
                    },
                  },
                  { status: 403 },
                );
              }
              writes.push(
                parseIcebergJson(options.body).updates.map(
                  (update) => update.action,
                ),
              );
              return fetch(url, options);
            }
            assert.equal(token, 'Bearer catalog-token');
            const response = await fetch(url, options);
            if (!response.ok) {
              return response;
            }
            const body = parseIcebergJson(await response.text());
            return new Response(
              stringifyIcebergJson({
                ...body,
                config: { ...body.config, token: 'table-token' },
              }),
              { status: response.status, headers: response.headers },
            );
          },
        });
        await scoped.transaction(target, (tx) =>
          tx.updateProperties({ scoped: 'yes' }),
        );
        await scoped.updatePartitionSpec(target, [
          { 'source-id': 1, name: 'bucket', transform: 'bucket[4]' },
        ]);
        const appended = await scoped.append(target, [{ id: 5n }]);
        const snapshotId = appended.metadata['current-snapshot-id'];
        await scoped.setRef(target, 'checkpoint', snapshotId, 'tag');
        await scoped.writePartitionStatistics(target);
        assert.deepEqual(writes, [
          ['set-properties'],
          ['add-spec', 'set-default-spec'],
          ['add-snapshot', 'set-snapshot-ref'],
          ['set-snapshot-ref'],
          ['set-partition-statistics'],
        ]);
        const loaded = await catalog.openTable(target);
        assert.equal(loaded.metadata.properties.scoped, 'yes');
        assert.equal(
          loaded.metadata.refs.checkpoint['snapshot-id'],
          snapshotId,
        );
        assert.equal(
          loaded.metadata['partition-statistics'][0]['snapshot-id'],
          snapshotId,
        );
        assert.deepEqual(await Array.fromAsync(loaded.scan()), [{ id: 5n }]);
        await catalog.dropTable(target);
      },
    );

    await t.test(
      'backs off and rebases after a Java catalog commit conflict',
      async (subtest) => {
        const target = { namespace, name: 'commit_retry_backoff' };
        const path = '/v1/namespaces/test/tables/commit_retry_backoff';
        const minWaitMs = 120;
        await catalog.createTable(target, schema, {
          properties: {
            'format-version': '3',
            'commit.retry.min-wait-ms': String(minWaitMs),
          },
        });
        subtest.after(() => catalog.dropTable(target));
        const statuses = [];
        let conflictAt;
        let retriedAt;
        const writer = await connect({
          async fetch(url, request) {
            if (url.pathname !== path || request.method !== 'POST') {
              return fetch(url, request);
            }
            if (statuses.length === 0) {
              await catalog.append(target, [{ id: 1n }]);
            } else {
              retriedAt = performance.now();
            }
            const response = await fetch(url, request);
            statuses.push(response.status);
            if (response.status === 409) {
              conflictAt = performance.now();
            }
            return response;
          },
        });
        const committed = await writer.append(target, [{ id: 2n }], {
          retries: 1,
        });
        assert.deepEqual(statuses, [409, 200]);
        assert.ok(retriedAt - conflictAt >= minWaitMs - 2);
        assert.equal(committed.metadata['last-sequence-number'], 2n);
        assert.deepEqual(
          (await Array.fromAsync(catalog.scan(target, { planning: 'server' })))
            .map((row) => row.id)
            .sort(),
          [1n, 2n],
        );
      },
    );

    await t.test(
      'creates, versions, rolls back, and registers views through the Java catalog',
      async () => {
        const original = { namespace, name: 'daily_counts' };
        const renamed = { namespace, name: 'event_counts' };
        const registered = { namespace, name: 'registered_counts' };
        const definition = (sql, defSchema = schema) => ({
          schema: defSchema,
          representations: ['spark', 'trino'].map((dialect) => ({
            type: 'sql',
            dialect,
            sql,
          })),
          defaultNamespace: ['source', 'db'],
          defaultCatalog: 'warehouse',
        });
        assert.equal(await catalog.viewExists(original), false);
        const first = await catalog.createView(original, {
          ...definition('SELECT 1 AS id'),
          properties: { comment: 'A view', 'version.history.num-entries': '4' },
        });
        const uuid = first.metadata['view-uuid'];
        assert.equal(viewSql(first.metadata, 'TRINO').sql, 'SELECT 1 AS id');
        assert.deepEqual(
          parseViewMetadata(await localFileIO.read(first.metadataLocation)),
          first.metadata,
        );
        assert.equal(await catalog.viewExists(original), true);
        assert.deepEqual(
          await catalog.listViews(namespace, 1),
          [original],
        );
        assert.deepEqual(
          await catalog.loadView(original, { expectedUuid: uuid }),
          first,
        );

        const expanded = {
          ...schema,
          fields: [
            ...schema.fields,
            { id: 2, name: 'region', type: 'string', required: false },
          ],
        };
        const next = {
          ...definition("SELECT 2 AS id, 'north' AS region", expanded),
          summary: { 'engine-name': 'test' },
        };
        const replacement = await catalog.replaceView(original, next);
        assert.notEqual(replacement.metadataLocation, first.metadataLocation);
        assert.equal(replacement.metadata['view-uuid'], uuid);
        assert.equal(replacement.metadata.versions.length, 2);
        assert.equal(replacement.metadata.schemas.length, 2);
        assert.equal(
          viewSql(replacement.metadata, 'spark').sql,
          next.representations[0].sql,
        );
        assert.equal(
          replacement.metadata.schemas.find(
            (item) =>
              item['schema-id'] ===
              viewVersion(replacement.metadata)['schema-id'],
          ).fields[1].name,
          'region',
        );
        assert.equal(
          (await catalog.replaceView(original, next)).metadataLocation,
          replacement.metadataLocation,
        );
        const rolled = await catalog.rollbackView(
          original,
          viewVersion(first.metadata)['version-id'],
        );
        assert.equal(viewSql(rolled.metadata, 'spark').sql, 'SELECT 1 AS id');
        assert.deepEqual(
          rolled.metadata['version-log'].map((entry) => entry['version-id']),
          [
            viewVersion(first.metadata)['version-id'],
            viewVersion(replacement.metadata)['version-id'],
            viewVersion(first.metadata)['version-id'],
          ],
        );
        const properties = await catalog.commitView({
          identifier: original,
          requirements: [{ type: 'assert-view-uuid', uuid }],
          updates: [{ action: 'remove-properties', removals: ['comment'] }],
        });
        assert.equal(properties.metadata.properties.comment, undefined);
        await catalog.renameView(original, renamed);
        assert.equal(await catalog.viewExists(original), false);
        assert.equal(
          (await catalog.loadView(renamed)).metadata['view-uuid'],
          uuid,
        );

        const copy = {
          ...rolled.metadata,
          'view-uuid': randomUUID(),
          location: pathToFileURL(join(dir, 'registered-view')).href,
        };
        const registrationFile = pathToFileURL(
          join(dir, 'registered.metadata.json'),
        );
        await writeFile(registrationFile, stringifyIcebergJson(copy));
        const imported = await catalog.registerView(
          registered,
          registrationFile.href,
        );
        assert.deepEqual(imported.metadata, copy);
        assert.deepEqual(
          (await catalog.listViews(namespace, 1))
            .map((item) => item.name)
            .sort(),
          [renamed.name, registered.name].sort(),
        );
        await catalog.dropView(registered);
        await catalog.dropView(renamed);
        assert.deepEqual(
          await catalog.listViews(namespace),
          [],
        );
      },
    );
    const created = await catalog.createTable(id, schema, {
      properties: {
        'format-version': '2',
        'write.delete.mode': 'merge-on-read',
      },
    });
    assert.ok(created.metadataLocation);
    assert.deepEqual(await catalog.listTables(namespace, { pageSize: 1 }), [
      id,
    ]);
    await catalog.commitTable({
      identifier: id,
      requirements: [
        { type: 'assert-table-uuid', uuid: created.metadata['table-uuid'] },
      ],
      updates: [{ action: 'set-properties', updates: { changed: 'yes' } }],
    });
    assert.equal(
      (await catalog.loadTableMetadata(id)).metadata.properties.changed,
      'yes',
    );
    await assert.rejects(
      catalog.commitTable({
        identifier: id,
        requirements: [
          {
            type: 'assert-table-uuid',
            uuid: '00000000-0000-0000-0000-000000000000',
          },
        ],
        updates: [{ action: 'set-properties', updates: { changed: 'bad' } }],
      }),
      (error) => error instanceof RestCatalogError && error.status === 409,
    );
    await catalog.append(id, [{ id: 1n }], { format: 'avro' });
    await Promise.all([
      catalog.append(id, [{ id: 2n }]),
      catalog.append(id, [{ id: 3n }]),
    ]);
    const catalogTable = await catalog.openTable(id);
    const catalogRows = await Array.fromAsync(catalogTable.scan());
    assert.deepEqual(catalogRows.map((row) => row.id).sort(), [1n, 2n, 3n]);
    await catalog.deleteWhere(id, { op: 'in', column: 'id', values: [1n, 2n] });
    assert.deepEqual(
      await Array.fromAsync((await catalog.openTable(id)).scan()),
      [{ id: 3n }],
    );
    await t.test(
      'server-side planning reads Java file tasks after whole-file deletes',
      async () => {
        const plan = await catalog.planTableScan(id);
        assert.equal(
          plan.snapshotId,
          (await catalog.loadTableMetadata(id)).metadata['current-snapshot-id'],
        );
        assert.equal(plan.tasks.length, 1);
        assert.ok(plan.tasks.every((task) => task.deletes.length === 0));
        const reads = [];
        const scanner = await connect({
          fileIO: () => ({
            async read(path) {
              reads.push(path);
              return localFileIO.read(path);
            },
          }),
        });
        assert.deepEqual(
          await Array.fromAsync(
            scanner.scan(id, {
              columns: ['id'],
              where: { op: 'gte', column: 'id', value: 2n },
            }),
          ),
          [{ id: 3n }],
        );
        const [arrow] = await Array.fromAsync(
          scanRestArrow(scanner, id, {
            columns: ['id'],
            where: { op: 'gte', column: 'id', value: 2n },
            planning: 'server',
          }),
        );
        assert.deepEqual(Array.from(arrow.getChild('id')), [3n]);
        assert.equal(
          arrow.schema.fields[0].metadata['PARQUET:field_id'],
          '1',
        );
        assert.deepEqual(
          await Array.fromAsync(
            scanner.scan(id, {
              columns: ['id'],
              planning: 'server',
              where: {
                op: 'gte',
                left: { type: 'reference', name: 'id' },
                right: { type: 'literal', value: 2n },
              },
            }),
          ),
          [{ id: 3n }],
        );
        assert.ok(reads.length > 0);
        assert.ok(reads.every((path) => !path.includes('/metadata/')));
      },
    );
    await t.test(
      'server-side planning reads Java position deletes',
      async (subtest) => {
        const target = { namespace, name: 'position_delete_events' };
        await catalog.createTable(target, schema, {
          properties: {
            'format-version': '2',
            'write.delete.mode': 'merge-on-read',
          },
        });
        subtest.after(() => catalog.dropTable(target));
        await catalog.append(target, [{ id: 1n }, { id: 2n }, { id: 3n }]);
        await catalog.deleteWhere(target, {
          op: 'in',
          column: 'id',
          values: [1n, 2n],
        });
        const plan = await catalog.planTableScan(target);
        assert.equal(plan.tasks.length, 1);
        assert.ok(plan.tasks[0].deletes.length > 0);
        assert.deepEqual(
          await Array.fromAsync(
            catalog.scan(target, { planning: 'server' }),
          ),
          [{ id: 3n }],
        );
      },
    );
    await t.test(
      'plans incremental append ranges against Java v1, v2, and v3 tables',
      async () => {
        for (const version of [1, 2, 3]) {
          const target = { namespace, name: `append_range_v${version}` };
          await catalog.createTable(target, schema, {
            properties: { 'format-version': String(version) },
          });
          const base = await catalog.append(target, [{ id: 1n }]);
          const from = base.metadata['current-snapshot-id'];
          const first = await catalog.append(target, [{ id: 2n }, { id: 3n }], {
            format: 'avro',
          });
          const included = first.metadata['current-snapshot-id'];
          await catalog.deleteWhere(target, {
            op: 'eq',
            column: 'id',
            value: 2n,
          });
          await catalog.replacePartitions(target, [{ id: 4n }]);
          const precise = 9_007_199_254_740_993n;
          const last = await catalog.append(target, [{ id: precise }]);
          const to = last.metadata['current-snapshot-id'];
          const requests = [];
          const reads = [];
          const scanner = await connect({
            fileIO: () => ({
              async read(path) {
                reads.push(path);
                return localFileIO.read(path);
              },
            }),
            async fetch(url, request) {
              if (request.method === 'POST' && url.pathname.endsWith('/plan')) {
                const body = parseIcebergJson(request.body);
                for (const key of ['start-snapshot-id', 'end-snapshot-id']) {
                  assert.ok(
                    typeof body[key] === 'number' ||
                      typeof body[key] === 'bigint',
                  );
                  body[key] = BigInt(body[key]);
                }
                requests.push(body);
              }
              return fetch(url, request);
            },
          });
          const options = {
            fromSnapshotExclusive: from,
            toSnapshot: to,
            columns: ['id'],
            serverStart: 'inclusive',
            where: { op: 'neq', column: 'id', value: 3n },
          };
          const plan = await scanner.planTableAppendScan(target, options);
          assert.equal(plan.snapshotId, to);
          assert.equal(plan.tasks.length, 2);
          assert.ok(plan.tasks.every((task) => task.deletes.length === 0));
          const rows = await Array.fromAsync(
            scanner.scanAppends(target, {
              ...options,
              planning: 'server',
              fileConcurrency: 2,
              rowGroupConcurrency: 3,
            }),
          );
          assert.deepEqual(rows.map((row) => row.id).sort(), [2n, precise]);
          assert.ok(
            reads.length > 0 &&
              reads.every((path) => !path.includes('/metadata/')),
          );
          assert.deepEqual(
            requests,
            [0, 1].map(() => ({
              'start-snapshot-id': included,
              'end-snapshot-id': to,
              'use-snapshot-schema': false,
              'case-sensitive': true,
              select: ['id'],
              filter: { type: 'not-eq', term: 'id', value: 3 },
            })),
          );
          const clientRows = await Array.fromAsync(
            catalog.scanAppends(target, { ...options, planning: 'client' }),
          );
          assert.deepEqual(clientRows.map((row) => row.id).sort(), [
            2n,
            precise,
          ]);
          assert.deepEqual(
            await Array.fromAsync(
              scanner.scanAppends(target, {
                fromSnapshotInclusive: to,
                toSnapshot: to,
                planning: 'server',
                serverStart: 'inclusive',
              }),
            ),
            [{ id: precise }],
          );
          if (version === 3) {
            reads.length = 0;
            const byId = (left, right) => {
              if (left.id === right.id) {
                return 0;
              }
              if (left.id < right.id) {
                return -1;
              }
              return 1;
            };
            const lineageOptions = { ...options, lineage: true };
            const serverLineage = await Array.fromAsync(
              scanner.scanAppends(target, {
                ...lineageOptions,
                planning: 'server',
              }),
            );
            const originalLineage = await Array.fromAsync(
              catalog.scanAppends(target, {
                ...lineageOptions,
                planning: 'client',
              }),
            );
            assert.deepEqual(
              serverLineage.sort(byId),
              originalLineage.sort(byId),
            );
            if (
              plan.tasks.some((task) => task.dataSequenceNumber === undefined)
            ) {
              assert.ok(reads.some((path) => path.includes('/metadata/')));
            }
          }
          await catalog.dropTable(target);
        }
      },
    );
    await t.test(
      'submits explicit and automatic scan and commit reports to Java',
      async () => {
        const target = { namespace, name: 'reported_events' };
        const reports = [];
        const reporter = await connect({
          properties: { 'rest-metrics-reporting-enabled': 'true' },
          async fetch(url, request) {
            const result = await fetch(url, request);
            if (url.pathname.endsWith('/metrics')) {
              reports.push({
                status: result.status,
                report: parseIcebergJson(request.body),
              });
            }
            return result;
          },
        });
        await reporter.createTable(target, schema, {
          properties: { 'format-version': '3' },
        });
        const precise = 9_007_199_254_740_993n;
        const table = await reporter.append(target, [{ id: precise }]);
        const snapshotId = table.metadata['current-snapshot-id'];
        await reporter.flushMetrics();
        const where = { op: 'eq', column: 'id', value: precise };
        for (const planning of ['client', 'server']) {
          assert.deepEqual(
            await Array.fromAsync(
              reporter.scan(target, { planning, where, columns: ['id'] }),
            ),
            [{ id: precise }],
          );
          await reporter.flushMetrics();
        }
        await reporter.reportMetrics(target, {
          'report-type': 'scan-report',
          'table-name': 'test.reported_events',
          'snapshot-id': snapshotId,
          filter: true,
          'schema-id': 0,
          'projected-field-ids': [1],
          'projected-field-names': ['id'],
          metrics: {
            'total-planning-duration': {
              'time-unit': 'nanoseconds',
              count: 1,
              'total-duration': 9_223_372_036_854_775_807n,
            },
          },
        });
        assert.deepEqual(
          reports.map((item) => item.status),
          [204, 204, 204, 204],
        );
        assert.deepEqual(
          reports.map((item) => item.report['report-type']),
          ['commit-report', 'scan-report', 'scan-report', 'scan-report'],
        );
        assert.deepEqual(
          reports.map((item) => BigInt(item.report['snapshot-id'])),
          Array(4).fill(snapshotId),
        );
        assert.deepEqual(reports[0].report.metrics['added-data-files'], {
          unit: 'count',
          value: 1,
        });
        assert.deepEqual(reports[1].report.metrics['scanned-data-manifests'], {
          unit: 'count',
          value: 1,
        });
        assert.deepEqual(reports[2].report.filter, {
          type: 'eq',
          term: 'id',
          value: '[redacted]',
        });
        assert.equal(
          reports[3].report.metrics['total-planning-duration'][
            'total-duration'
          ],
          9_223_372_036_854_775_807n,
        );
        const second = { namespace, name: 'reported_events_second' };
        await reporter.createTable(second, schema, {
          properties: { 'format-version': '2' },
        });
        const changes = [];
        const expected = new Map();
        for (const identifier of [target, second]) {
          const { metadata } = await reporter.loadTableMetadata(identifier);
          const current = metadata.snapshots?.find(
            (item) => item['snapshot-id'] === metadata['current-snapshot-id'],
          );
          const spec = defaultPartitionSpec(metadata);
          const { files } = await writeDataFiles(
            localFileIO,
            metadata,
            metadata.location,
            [{ id: 42n }],
            {},
          );
          const receipt = await stageSnapshot(localFileIO, metadata, current, {
            groups: [{ content: 0, spec, files }],
            removed: [],
            summary: appendSummary(files),
          });
          changes.push({
            identifier,
            requirements: [
              { type: 'assert-table-uuid', uuid: metadata['table-uuid'] },
              {
                type: 'assert-ref-snapshot-id',
                ref: 'main',
                'snapshot-id': current?.['snapshot-id'] ?? null,
              },
            ],
            updates: snapshotUpdates(metadata, 'main', receipt),
          });
          expected.set(namespace.join('.') + '.' + identifier.name, [
            receipt.snapshot['snapshot-id'],
            receipt.snapshot['sequence-number'],
          ]);
        }
        await reporter.commitTransaction(changes);
        await reporter.flushMetrics();
        const transactionReports = reports.slice(4);
        assert.equal(transactionReports.length, 2);
        for (const { status, report } of transactionReports) {
          assert.equal(status, 204);
          assert.equal(report['report-type'], 'commit-report');
          assert.deepEqual(
            [BigInt(report['snapshot-id']), BigInt(report['sequence-number'])],
            expected.get(report['table-name']),
          );
        }
        await reporter.dropTable(second);
        await reporter.dropTable(target);
      },
    );
    await t.test(
      'enforces catalog rules on Java-planned scans after applying position deletes',
      async (subtest) => {
        const target = { namespace, name: 'restricted_position_deletes' };
        await catalog.createTable(target, schema, {
          properties: {
            'format-version': '2',
            'write.delete.mode': 'merge-on-read',
          },
        });
        subtest.after(() => catalog.dropTable(target));
        await catalog.append(target, [{ id: 1n }, { id: 2n }, { id: 3n }]);
        await catalog.deleteWhere(target, {
          op: 'in',
          column: 'id',
          values: [1n, 2n],
        });
        const restricted = await connect({
          async fetch(url, request) {
            const result = await fetch(url, request);
            if (
              !result.ok ||
              request.method !== 'GET' ||
              !url.pathname.endsWith('/tables/restricted_position_deletes')
            ) {
              return result;
            }
            const table = parseIcebergJson(await result.text());
            table['read-restrictions'] = {
              'required-row-filter': {
                type: 'gt-eq',
                left: { type: 'reference', id: 1 },
                right: 2,
              },
              'required-column-projections': [
                { 'field-id': 1, action: 'mask-to-fixed-value' },
              ],
            };
            return new Response(stringifyIcebergJson(table), {
              status: result.status,
              headers: result.headers,
            });
          },
        });
        for (const planning of ['server', 'client']) {
          assert.deepEqual(
            await Array.fromAsync(
              restricted.scan(target, {
                planning,
                where: { op: 'eq', column: 'id', value: 0n },
                fileConcurrency: 3,
              }),
            ),
            [{ id: 0n }],
          );
          assert.deepEqual(
            await Array.fromAsync(
              restricted.scanColumns(target, {
                planning,
                where: { op: 'eq', column: 'id', value: 0n },
                batchSize: 1,
                fileConcurrency: 3,
              }),
            ),
            [{ rowCount: 1, columns: { id: [0n] } }],
          );
        }
      },
    );
    await t.test(
      'reads Java file tasks with unfamiliar v3 transform metadata',
      async () => {
        const target = { namespace, name: 'future_partition' };
        const typed = {
          ...schema,
          fields: [
            ...schema.fields,
            { id: 2, name: 'region', type: 'string', required: false },
          ],
        };
        await catalog.createTable(target, typed, {
          properties: { 'format-version': '3' },
          partitionSpec: {
            'spec-id': 0,
            fields: [
              {
                'source-id': 1,
                'field-id': 1000,
                name: 'key',
                transform: 'identity',
              },
            ],
          },
        });
        const value = 9_007_199_254_740_999n;
        await catalog.append(target, [{ id: value, region: 'north' }]);
        const compatible = await connect({
          async fetch(url, request) {
            const result = await fetch(url, request);
            if (
              !result.ok ||
              request.method !== 'GET' ||
              !url.pathname.endsWith('/tables/future_partition')
            ) {
              return result;
            }
            const table = parseIcebergJson(await result.text());
            const partition = table.metadata['partition-specs'].find(
              (spec) => spec['spec-id'] === table.metadata['default-spec-id'],
            );
            const field = partition.fields[0];
            field['source-ids'] = [field['source-id'], 2];
            field.transform = 'custom_key';
            delete field['source-id'];
            return new Response(stringifyIcebergJson(table), {
              status: result.status,
              headers: result.headers,
            });
          },
        });
        const plan = await compatible.planTableScan(target);
        assert.deepEqual(
          plan.tasks.map((task) => task.file.partition),
          [{ key: value }],
        );
        for (const planning of ['server', 'client']) {
          assert.deepEqual(
            await Array.fromAsync(compatible.scan(target, { planning })),
            [{ id: value, region: 'north' }],
          );
        }
        await catalog.dropTable(target);
      },
    );
    let moved = false;
    const racing = await connect({
      async fetch(url, options) {
        if (
          !moved &&
          options.method === 'POST' &&
          url.pathname.endsWith('/tables/events')
        ) {
          moved = true;
          await catalog.append(id, [{ id: 4n }]);
        }
        return fetch(url, options);
      },
    });
    await assert.rejects(
      racing.deleteWhere(id, { op: 'gte', column: 'id', value: 3n }),
      CommitConflictError,
    );
    assert.deepEqual(
      (await Array.fromAsync((await catalog.openTable(id)).scan()))
        .map((row) => row.id)
        .sort(),
      [3n, 4n],
    );
    const branchPoint = (await catalog.loadTableMetadata(id)).metadata[
      'current-snapshot-id'
    ];
    await catalog.commitTable({
      identifier: id,
      requirements: [
        { type: 'assert-ref-snapshot-id', ref: 'draft', 'snapshot-id': null },
      ],
      updates: [
        {
          action: 'set-snapshot-ref',
          'ref-name': 'draft',
          type: 'branch',
          'snapshot-id': branchPoint,
        },
      ],
    });
    let rewriteAttempts = 0;
    const rewriting = await connect({
      async fetch(url, options) {
        if (
          options.method === 'POST' &&
          url.pathname.endsWith('/tables/events')
        ) {
          rewriteAttempts++;
          if (rewriteAttempts === 1) {
            await catalog.append(id, [{ id: 6n }], { branch: 'draft' });
          }
          if (rewriteAttempts === 2) {
            await catalog.append(id, [{ id: 5n }]);
          }
        }
        return fetch(url, options);
      },
    });
    const rewrite = await rewriting.rewriteManifests(id);
    assert.equal(rewriteAttempts, 3);
    assert.equal(
      rewrite.metadata.snapshots.at(-1).summary['manifests-created'],
      '1',
    );
    assert.equal(
      rewrite.metadata.snapshots.at(-1).summary['entries-processed'],
      '3',
    );
    const rewritten = await catalog.openTable(id);
    assert.deepEqual(
      (await Array.fromAsync(rewritten.scan())).map((row) => row.id).sort(),
      [3n, 4n, 5n],
    );
    assert.deepEqual(
      (await Array.fromAsync(rewritten.scan({ ref: 'draft' })))
        .map((row) => row.id)
        .sort(),
      [3n, 4n, 6n],
    );
    const compacted = await catalog.compact(id, {
      selection: { rewriteAll: true },
      format: 'avro',
    });
    assert.equal(
      compacted.metadata.snapshots.at(-1).summary.operation,
      'replace',
    );
    const compactedTable = await catalog.openTable(id);
    assert.deepEqual(
      (await Array.fromAsync(compactedTable.scan()))
        .map((row) => row.id)
        .sort(),
      [3n, 4n, 5n],
    );
    assert.equal((await compactedTable.planFiles()).length, 1);
    const destination = { namespace, name: 'renamed' };
    await catalog.renameTable(id, destination);
    assert.equal(await catalog.tableExists(id), false);
    assert.equal(await catalog.tableExists(destination), true);
    await catalog.dropTable(destination);

    let local = await LocalTable.create(join(dir, 'registered'), schema, {
      formatVersion: 3,
    });
    local = await local.append([{ id: 9223372036854775807n }]);
    await catalog.registerTable(id, local.metadataLocation);
    const opened = await catalog.openTable(id);
    assert.deepEqual(await Array.fromAsync(opened.scan()), [
      { id: 9223372036854775807n },
    ]);
    const appended = await catalog.append(id, [{ id: 42n }], {
      format: 'avro',
    });
    assert.equal(appended.metadata['next-row-id'], 2n);
    const newest = await catalog.openTable(id);
    const ids = (await Array.fromAsync(newest.scan({ lineage: true })))
      .sort((a, b) => Number(a._row_id - b._row_id))
      .map((row) => [row.id, row._row_id]);
    assert.deepEqual(ids, [
      [9223372036854775807n, 0n],
      [42n, 1n],
    ]);
    await catalog.dropTable(id);
    const v1 = { namespace, name: 'legacy' };
    const legacy = await catalog.createTable(v1, schema, {
      properties: { 'format-version': '1' },
    });
    assert.equal(legacy.metadata['format-version'], 1);
    await catalog.append(v1, [{ id: 7n }, { id: 8n }], { format: 'avro' });
    const deleted = await catalog.deleteWhere(v1, {
      op: 'eq',
      column: 'id',
      value: 8n,
    });
    assert.equal(
      deleted.metadata.snapshots.at(-1).summary.operation,
      'overwrite',
    );
    assert.deepEqual(
      await Array.fromAsync((await catalog.openTable(v1)).scan()),
      [{ id: 7n }],
    );
    await catalog.dropTable(v1);

    await t.test(
      'publishes an audited snapshot and rejects a concurrent change to its source ref',
      async () => {
        const audited = { namespace, name: 'audited' };
        await catalog.createTable(audited, schema, {
          properties: { 'format-version': '3' },
        });
        const start = (await catalog.append(audited, [{ id: 1n }])).metadata[
          'current-snapshot-id'
        ];
        await catalog.setRef(audited, 'audit', start, 'branch', {
          minSnapshotsToKeep: 3,
          maxRefAgeMs: 100000n,
        });
        const candidate = await catalog.append(audited, [{ id: 2n }], {
          branch: 'audit',
        });
        const validated = candidate.metadata.refs.audit['snapshot-id'];
        let moved = false;
        const concurrent = await connect({
          async fetch(url, options) {
            if (
              !moved &&
              options.method === 'POST' &&
              url.pathname.endsWith('/tables/audited')
            ) {
              moved = true;
              await catalog.append(audited, [{ id: 3n }], { branch: 'audit' });
            }
            return fetch(url, options);
          },
        });
        await assert.rejects(
          concurrent.fastForwardBranch(audited, 'main', 'audit', {
            expectedSnapshotId: validated,
          }),
          (error) => error instanceof RestCatalogError && error.status === 409,
        );
        assert.equal(moved, true);
        assert.equal(
          (await catalog.loadTableMetadata(audited))
            .metadata['current-snapshot-id'],
          start,
        );
        await assert.rejects(
          catalog.fastForwardBranch(audited, 'main', 'audit', {
            expectedSnapshotId: validated,
          }),
          /has moved/,
        );
        await catalog.setRef(audited, 'validated', validated, 'tag');
        let interrupted = false;
        const publishing = await connect({
          async fetch(url, options) {
            const response = await fetch(url, options);
            if (
              !interrupted &&
              response.ok &&
              options.method === 'POST' &&
              url.pathname.endsWith('/tables/audited')
            ) {
              interrupted = true;
              return new Response(
                JSON.stringify({
                  error: {
                    type: 'ServiceUnavailableException',
                    message: 'Reply lost',
                  },
                }),
                { status: 503 },
              );
            }
            return response;
          },
        });
        const published = await publishing.fastForwardBranch(
          audited,
          'main',
          'validated',
          { expectedSnapshotId: validated },
        );
        assert.equal(interrupted, true);
        assert.equal(published.metadata['current-snapshot-id'], validated);
        assert.equal(
          published.metadata['snapshot-log'].at(-1)['snapshot-id'],
          validated,
        );
        assert.equal(published.metadata.snapshots.length, 3);
        const renamed = await catalog.renameBranch(audited, 'audit', 'review');
        assert.equal(renamed.metadata.refs.audit, undefined);
        assert.deepEqual(
          renamed.metadata.refs.review,
          published.metadata.refs.audit,
        );
        const removed = await catalog.removeRef(audited, 'validated');
        assert.equal(removed.metadata.refs.validated, undefined);
        const table = await catalog.openTable(audited);
        assert.deepEqual(
          (await Array.fromAsync(table.scan())).map((row) => row.id).sort(),
          [1n, 2n],
        );
        assert.deepEqual(
          (await Array.fromAsync(table.scan({ ref: 'review' })))
            .map((row) => row.id)
            .sort(),
          [1n, 2n, 3n],
        );
        assert.equal(
          (await catalog.rollback(audited, start)).metadata[
            'current-snapshot-id'
          ],
          start,
        );
        await catalog.dropTable(audited);
      },
    );

    await t.test(
      'commits prewritten data and delete files to the Java catalog atomically',
      async () => {
        const target = { namespace, name: 'prewritten_delta' };
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '2' },
        });
        const base = await catalog.append(target, [{ id: 1n }, { id: 2n }], {
          format: 'avro',
        });
        const [{ file }] = await (await catalog.openTable(target)).planFiles();
        const data = pathToFileURL(join(dir, 'prewritten-delta-data.avro'));
        const deletion = pathToFileURL(
          join(dir, 'prewritten-delta-delete.avro'),
        );
        const bytes = encodeRows(schema, [{ id: 3n }]);
        const positions = encodeRows(positionSchema, [
          { file_path: file.path, pos: 0n },
        ]);
        await Promise.all([
          writeFile(data, bytes),
          writeFile(deletion, positions),
        ]);
        const committed = await catalog.rowDelta(
          target,
          {
            addDataFiles: [
              {
                path: data.href,
                format: 'AVRO',
                fileSize: bytes.length,
                recordCount: 1,
              },
            ],
            addDeleteFiles: [
              {
                path: deletion.href,
                format: 'AVRO',
                content: FileContent.PositionDeletes,
                fileSize: positions.length,
                recordCount: 1,
                referencedDataFile: file.path,
              },
            ],
          },
          {
            validateFromSnapshot: base.metadata['current-snapshot-id'],
            validateDataFilesExist: [file.path],
          },
        );
        assert.equal(committed.metadata.snapshots.length, 2);
        assert.deepEqual(
          (await Array.fromAsync(catalog.scan(target, { planning: 'server' })))
            .map((row) => row.id)
            .sort(),
          [2n, 3n],
        );
        const stale = pathToFileURL(join(dir, 'prewritten-delta-stale.avro'));
        const oldRows = encodeRows(schema, [{ id: 1n }, { id: 2n }]);
        await writeFile(stale, oldRows);
        await assert.rejects(catalog.rewriteFiles(target, {
          removeDataFiles: [file.path],
          addDataFiles: [{
            path: stale.href,
            format: 'AVRO',
            fileSize: oldRows.length,
            recordCount: 2,
          }],
        }), {
          icebergCode: 'COMMIT_CONFLICT', message: /New delete file may affect/,
        });
        await catalog.dropTable(target);
      },
    );

    await t.test(
      'updates retained snapshots and guards expiry on the Java catalog',
      async () => {
        const target = { namespace, name: 'snapshot_maintenance' };
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '3' },
        });
        const first = selectSnapshot(
          (await catalog.append(target, [{ id: 1n }])).metadata,
        );
        const blobs = [
          {
            type: 'test-statistics-v1',
            fields: [1],
            data: Buffer.from('snapshot statistics'),
          },
        ];
        const withStats = await catalog.writeTableStatistics(target, blobs);
        const oldStatisticsPath =
          withStats.metadata.statistics[0]['statistics-path'];
        const staged = await catalog.append(target, [{ id: 2n }], {
          stageOnly: true,
        });
        const unpublished = staged.metadata.snapshots.find(
          (snapshot) => snapshot['snapshot-id'] !== first['snapshot-id'],
        );
        const head = selectSnapshot(
          (await catalog.append(target, [{ id: 3n }])).metadata,
        );
        assert.equal(head.summary['changed-partition-count'], '1');
        const rolled = await catalog.rollbackToTime(
          target,
          head['timestamp-ms'],
        );
        assert.equal(
          rolled.metadata['current-snapshot-id'],
          first['snapshot-id'],
        );
        const published = await catalog.setCurrentSnapshot(
          target,
          unpublished['snapshot-id'],
        );
        assert.equal(
          published.metadata['current-snapshot-id'],
          unpublished['snapshot-id'],
        );
        await catalog.setCurrentSnapshot(target, head['snapshot-id']);
        await catalog.writeTableStatistics(target, blobs);
        const removed = await catalog.removeStatistics(
          target,
          head['snapshot-id'],
        );
        assert.deepEqual(
          removed.metadata.statistics.map((file) => file['snapshot-id']),
          [first['snapshot-id']],
        );
        const tagged = await catalog.setRef(
          target,
          'short_lived',
          first['snapshot-id'],
          'tag',
          { maxRefAgeMs: 1n },
        );
        const now = removed.metadata['last-updated-ms'] + 1000;
        const expired = await catalog.expireSnapshots(target, {
          olderThan: now,
          now,
          cleanupLevel: 'metadata-only',
        });
        assert.notEqual(expired.metadataLocation, tagged.metadataLocation);
        assert.ok(!expired.metadata.snapshots.some(
          (snapshot) =>
            snapshot['snapshot-id'] === first['snapshot-id'] ||
            snapshot['snapshot-id'] === unpublished['snapshot-id'],
        ));
        assert.equal(expired.metadata.refs.short_lived, undefined);
        assert.equal(expired.metadata.statistics.length, 0);
        await assert.rejects(localFileIO.read(oldStatisticsPath), {
          code: 'ENOENT',
        });
        assert.deepEqual(
          (await Array.fromAsync(catalog.scan(target)))
            .map((row) => row.id)
            .sort(),
          [1n, 3n],
        );
        await catalog.dropTable(target);
      },
    );

    await t.test(
      'commits an atomic schema editor and reads historic fields through the Java catalog',
      async () => {
        const target = { namespace, name: 'schema_editor' };
        const details = {
          id: 2,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 3, name: 'code', type: 'string', required: false }],
          },
        };
        const input = { ...schema, fields: [...schema.fields, details] };
        const created = await catalog.createTable(target, input, {
          properties: { 'format-version': '3' },
        });
        await catalog.append(target, [{ id: 1n, details: { code: 'old' } }]);
        const incoming = {
          ...input,
          fields: [
            {
              ...details,
              type: {
                ...details.type,
                fields: [
                  { id: 40, name: 'alternate', type: 'int', required: true },
                ],
              },
            },
          ],
        };
        const updated = await catalog.updateSchema(target, (edit) =>
          edit
            .renameColumn('details.code', 'label')
            .addColumn('units', 'int', {
              parent: 'details',
              required: true,
              defaultValue: 2,
            })
            .unionByNameWith(incoming)
            .moveAfter('details.label', 'details.alternate'),
        );
        const [units, alternate, label] =
          updated.metadata.schemas.at(-1).fields[1].type.fields;
        assert.equal(
          updated.metadata['current-schema-id'],
          created.metadata['current-schema-id'] + 1,
        );
        assert.equal(alternate.required, false);
        assert.equal(units['initial-default'], 2);
        assert.equal(label.id, 3);
        assert.deepEqual(await Array.fromAsync(catalog.scan(target)), [
          { id: 1n, details: { units: 2, alternate: null, label: 'old' } },
        ]);
        await catalog.dropTable(target);
      },
    );

    await t.test(
      'reuses equivalent partition transforms and stable field IDs on the Java catalog',
      async () => {
        const target = { namespace, name: 'partition_evolution' };
        const bucket = {
          'source-id': 1,
          'field-id': 1000,
          name: 'id_bucket',
          transform: 'bucket[4]',
        };
        const created = await catalog.createTable(target, schema, {
          partitionSpec: { 'spec-id': 0, fields: [bucket] },
        });
        const same = await catalog.updatePartitionSpec(target, [
          { ...bucket, transform: 'bucket[004]' },
        ]);
        assert.equal(same.metadataLocation, created.metadataLocation);
        const renamed = await catalog.updatePartitionSpec(target, [
          { 'source-id': 1, name: 'part', transform: 'bucket[004]' },
        ]);
        const spec = renamed.metadata['partition-specs'].find(
          (item) => item['spec-id'] === renamed.metadata['default-spec-id'],
        );
        assert.deepEqual(spec.fields, [{ ...bucket, name: 'part' }]);
        assert.equal(renamed.metadata['last-partition-id'], 1000);
        const restored = await catalog.updatePartitionSpec(target, [
          { ...bucket, transform: 'bucket[0004]' },
        ]);
        assert.equal(
          restored.metadata['default-spec-id'],
          created.metadata['default-spec-id'],
        );
        assert.equal(restored.metadata['partition-specs'].length, 2);
        await catalog.dropTable(target);
      },
    );

    await t.test(
      'replaces only touched partitions and handles concurrent partition writes',
      async () => {
        const partitioned = { namespace, name: 'partitioned' };
        const input = {
          ...schema,
          fields: [
            ...schema.fields,
            { id: 2, name: 'part', type: 'string', required: false },
          ],
        };
        await catalog.createTable(partitioned, input, {
          properties: { 'format-version': '3' },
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
        const original = [
          { id: 1n, part: 'a' },
          { id: 2n, part: 'b' },
        ];
        const first = await catalog.append(partitioned, original, {
          partitionWriter: { mode: 'clustered' },
        });
        const snapshotId = first.metadata['current-snapshot-id'];
        await assert.rejects(
          catalog.append(partitioned, [...original, { id: 3n, part: 'a' }], {
            partitionWriter: { mode: 'clustered' },
          }),
          /returned to a completed partition/,
        );
        assert.equal(
          (await catalog.loadTableMetadata(partitioned)).metadata[
            'current-snapshot-id'
          ],
          snapshotId,
        );
        const replacement = (concurrent, incoming) =>
          (async function* () {
            await catalog.append(partitioned, [concurrent]);
            yield incoming;
          })();
        const committed = await catalog.replacePartitions(
          partitioned,
          replacement({ id: 3n, part: 'b' }, { id: 4n, part: 'a' }),
        );
        assert.equal(
          committed.metadata.snapshots.at(-1).summary.operation,
          'overwrite',
        );
        await assert.rejects(
          catalog.replacePartitions(
            partitioned,
            replacement({ id: 5n, part: 'a' }, { id: 6n, part: 'a' }),
          ),
          CommitConflictError,
        );
        const afterConflict = await catalog.openTable(partitioned);
        const all = async (table) =>
          (await Array.fromAsync(table.scan())).map((row) => row.id).sort();
        assert.deepEqual(await all(afterConflict), [2n, 3n, 4n, 5n]);
        await catalog.replacePartitions(
          partitioned,
          replacement({ id: 7n, part: 'a' }, { id: 8n, part: 'a' }),
          { conflict: 'replace-latest' },
        );
        const final = await catalog.openTable(partitioned);
        assert.deepEqual(await all(final), [2n, 3n, 8n]);
        assert.deepEqual(
          (await Array.fromAsync(final.scan({ snapshotId })))
            .map((row) => row.id)
            .sort(),
          [1n, 2n],
        );
        let lost = false;
        const statisticsClient = await connect({
          async fetch(url, options) {
            const response = await fetch(url, options);
            if (
              response.ok &&
              options.method === 'POST' &&
              url.pathname.endsWith('/tables/partitioned')
            ) {
              lost = true;
              return new Response(
                JSON.stringify({
                  error: {
                    type: 'ServiceUnavailableException',
                    message: 'Reply lost',
                  },
                }),
                { status: 503 },
              );
            }
            return response;
          },
        });
        const statsCommit = await statisticsClient.writePartitionStatistics(
          partitioned,
          { format: 'avro' },
        );
        assert.equal(lost, true);
        assert.equal(
          statsCommit.metadata['current-snapshot-id'],
          final.metadata['current-snapshot-id'],
        );
        lost = false;
        const tableStats = await statisticsClient.writeTableStatistics(
          partitioned,
          [
            {
              type: 'example-statistics-v1',
              fields: [1],
              data: Buffer.from('REST statistics'),
              'compression-codec': 'zstd',
            },
          ],
        );
        assert.equal(lost, true);
        assert.equal(
          tableStats.metadata['current-snapshot-id'],
          final.metadata['current-snapshot-id'],
        );
        const withStatistics = await catalog.openTable(partitioned);
        const registered = await withStatistics.readPartitionStatistics();
        assert.deepEqual(
          registered.map((row) => [row.partition.part, row.total_record_count]),
          [
            ['a', 1n],
            ['b', 2n],
          ],
        );
        const puffin = await withStatistics.readTableStatistics();
        assert.equal(puffin.blobs[0].type, 'example-statistics-v1');
        assert.deepEqual(
          await puffin.readBlob(0),
          Buffer.from('REST statistics'),
        );
        lost = false;
        const distinct = await statisticsClient.writeDistinctValueStatistics(
          partitioned,
          [1, 2],
        );
        assert.equal(lost, true);
        assert.equal(
          distinct.metadata['current-snapshot-id'],
          final.metadata['current-snapshot-id'],
        );
        const generated = await (
          await catalog.openTable(partitioned)
        ).readTableStatistics();
        assert.deepEqual(
          generated.blobs.map((blob) => [
            blob.fields[0],
            blob.type,
            blob.properties.ndv,
          ]),
          [
            [1, 'apache-datasketches-theta-v1', '3'],
            [2, 'apache-datasketches-theta-v1', '2'],
          ],
        );
        lost = false;
        let calls = 0;
        const updated = await statisticsClient.updateWhere(
          partitioned,
          { op: 'eq', column: 'id', value: 8n },
          ({ id }) => {
            calls++;
            return { id: id + 10n, part: 'c' };
          },
        );
        assert.equal(lost, true);
        assert.equal(calls, 1);
        assert.equal(
          updated.metadata.snapshots.at(-1).summary.operation,
          'overwrite',
        );
        assert.equal(
          updated.metadata.snapshots.at(-1)['parent-snapshot-id'],
          final.metadata['current-snapshot-id'],
        );
        const current = await catalog.openTable(partitioned);
        assert.deepEqual(await all(current), [18n, 2n, 3n]);
        const [changed] = await Array.fromAsync(
          current.scan({
            where: { op: 'eq', column: 'part', value: 'c' },
            lineage: true,
          }),
        );
        assert.equal(
          changed._last_updated_sequence_number,
          updated.metadata['last-sequence-number'],
        );
        lost = false;
        const equality = await statisticsClient.deleteEqual(
          partitioned,
          ['id'],
          [{ id: 18n, part: 'c' }],
          { partitionSpec: 'current', format: 'parquet' },
        );
        assert.equal(lost, true);
        assert.equal(
          equality.metadata.snapshots.at(-1).summary[
            'added-equality-delete-files'
          ],
          '1',
        );
        assert.deepEqual(await all(await catalog.openTable(partitioned)), [
          2n,
          3n,
        ]);
        await catalog.dropTable(partitioned);
      },
    );

    await t.test(
      'evolves and restores partition specs through the Java REST catalog',
      async () => {
        for (const version of [1, 2, 3]) {
          const identifier = {
            namespace,
            name: `evolving_partitions_v${version}`,
          };
          const identity = {
            'source-id': 1,
            name: 'id',
            transform: 'identity',
          };
          await catalog.createTable(identifier, schema, {
            properties: { 'format-version': String(version) },
            partitionSpec: {
              'spec-id': 0,
              fields: [{ ...identity, 'field-id': 1000 }],
            },
          });
          const original = await catalog.append(
            identifier,
            [{ id: 1n }, { id: 2n }],
            { format: 'avro' },
          );
          const noop = await catalog.updatePartitionSpec(identifier, [
            identity,
          ]);
          assert.equal(noop.metadataLocation, original.metadataLocation);
          const evolved = await catalog.updatePartitionSpec(
            identifier,
            version === 1 ? [{ ...identity, transform: 'void' }] : [],
          );
          assert.equal(evolved.metadata['default-spec-id'], 1);
          assert.equal(evolved.metadata['last-partition-id'], 1000);
          if (version > 1) {
            let lostReply = false;
            const recovering = await connect({
              async fetch(url, options) {
                const response = await fetch(url, options);
                if (
                  response.ok &&
                  options.method === 'POST' &&
                  url.pathname.endsWith(`/tables/${identifier.name}`)
                ) {
                  lostReply = true;
                  return new Response(
                    JSON.stringify({
                      error: {
                        type: 'ServiceUnavailableException',
                        message: 'Reply lost',
                      },
                    }),
                    { status: 503 },
                  );
                }
                return response;
              },
            });
            const restored = await recovering.updatePartitionSpec(identifier, [
              identity,
            ]);
            assert.equal(lostReply, true);
            assert.equal(restored.metadata['default-spec-id'], 0);
            assert.equal(restored.metadata['partition-specs'].length, 2);
            assert.equal(
              restored.metadata['current-snapshot-id'],
              original.metadata['current-snapshot-id'],
            );
            const overwrite = await catalog.replacePartitions(identifier, [
              { id: 1n },
            ]);
            assert.equal(
              overwrite.metadata.snapshots.at(-1).summary['deleted-data-files'],
              '1',
            );
            const rows = await Array.fromAsync(
              (await catalog.openTable(identifier)).scan(),
            );
            assert.deepEqual(rows.map((row) => row.id).sort(), [1n, 2n]);
          }
          await catalog.dropTable(identifier);
        }
      },
    );

    await t.test(
      'retries an append after concurrent schema and partition changes',
      async () => {
        const original = {
          ...schema,
          fields: [{ ...schema.fields[0], type: 'int' }],
        };
        const evolved = {
          ...schema,
          fields: [{ ...schema.fields[0], name: 'renamed' }],
        };
        const partition = {
          'source-id': 1,
          'field-id': 1000,
          name: 'p',
          transform: 'identity',
        };
        for (const version of [1, 2, 3]) {
          const target = {
            namespace,
            name: `append_across_evolution_v${version}`,
          };
          await catalog.createTable(target, original, {
            partitionSpec: { 'spec-id': 0, fields: [partition] },
            properties: {
              'format-version': String(version),
              'commit.retry.min-wait-ms': '0',
            },
          });
          try {
            let attempts = 0;
            const written = [];
            const table = await catalog.append(target, [{ id: 7 }], {
              format: 'avro',
              retries: 1,
              async onProgress(event) {
                if (event.phase === 'file') {
                  if (event.path.includes('/data/')) {
                    written.push(event.path);
                  }
                  return;
                }
                if (++attempts !== 1) {
                  return;
                }
                await catalog.updatePartitionSpec(
                  target,
                  version === 1 ? [{ ...partition, transform: 'void' }] : [],
                );
                await catalog.updateSchema(target, evolved);
                await catalog.append(target, [{ renamed: 3_000_000_000n }]);
              },
            });
            assert.equal(attempts, 2);
            assert.equal(table.metadata['default-spec-id'], 1);
            assert.equal(
              table.metadata.snapshots.at(-1)['schema-id'],
              table.metadata['current-schema-id'],
            );
            const opened = await catalog.openTable(target);
            const task = (await opened.planFiles()).find(
              (file) => file.specId === 0,
            );
            assert.deepEqual(written, [task.file.path]);
            assert.deepEqual(task.file.partition, { p: 7 });
            assert.deepEqual(
              (await Array.fromAsync(opened.scan()))
                .map((row) => row.renamed)
                .sort((a, b) => (a < b ? -1 : 1)),
              [7n, 3_000_000_000n],
            );
            const output = await Array.fromAsync(
              catalog.scan(target, version === 1 ? {} : { planning: 'server' }),
            );
            assert.deepEqual(
              output.map((row) => row.renamed).sort((a, b) => (a < b ? -1 : 1)),
              [7n, 3_000_000_000n],
            );
          } finally {
            await catalog.dropTable(target);
          }
        }
      },
    );

    await t.test(
      'retries V3 row ID allocation across branches after a V2 upgrade',
      async (t) => {
        const target = { namespace, name: 'v3_cross_branch_row_ids' };
        await catalog.createTable(target, schema, {
          properties: {
            'format-version': '2',
            'commit.retry.min-wait-ms': '0',
          },
        });
        t.after(() => catalog.dropTable(target));
        const legacy = await catalog.append(target, [{ id: 1n }]);
        const parent = legacy.metadata['current-snapshot-id'];
        await catalog.createRef(target, 'side', parent, 'branch');
        const upgraded = await catalog.upgrade(target, 3);
        assert.equal(upgraded.metadata['next-row-id'], 0n);

        let attempts = 0;
        const committed = await catalog.append(target, [{ id: 2n }], {
          retries: 1,
          async onProgress(event) {
            if (event.phase === 'commit' && ++attempts === 1) {
              await catalog.append(target, [{ id: 3n }], { branch: 'side' });
            }
          },
        });
        assert.equal(attempts, 2);
        const { metadata } = committed;
        const snapshots = new Map(metadata.snapshots.map((snapshot) =>
          [snapshot['snapshot-id'], snapshot]));
        const main = snapshots.get(metadata.refs.main['snapshot-id']);
        const side = snapshots.get(metadata.refs.side['snapshot-id']);
        assert.equal(side['first-row-id'], 0n);
        assert.equal(main['first-row-id'], side['added-rows']);
        assert.equal(
          metadata['next-row-id'], main['first-row-id'] + main['added-rows'],
        );
        const [mainRows, sideRows] = await Promise.all([
          Array.fromAsync(catalog.scan(target, { lineage: true })),
          Array.fromAsync(catalog.scan(target, { ref: 'side', lineage: true })),
        ]);
        assert.deepEqual(mainRows.map((row) => row.id).sort(), [1n, 2n]);
        assert.deepEqual(sideRows.map((row) => row.id).sort(), [1n, 3n]);
        const ids = [...mainRows, ...sideRows].map((row) => row._row_id);
        assert.ok(ids.every((id) => typeof id === 'bigint'));
        assert.equal(new Set(ids).size, ids.length);
        assert.equal(
          mainRows.find((row) => row.id === 2n)._last_updated_sequence_number,
          main['sequence-number'],
        );
        assert.equal(
          sideRows.find((row) => row.id === 3n)._last_updated_sequence_number,
          side['sequence-number'],
        );
      },
    );

    await t.test(
      'stages a v3 write and retries cherry-pick on the Java REST catalog',
      async () => {
        const stagedTable = { namespace, name: 'staged' };
        await catalog.createTable(stagedTable, schema, {
          properties: { 'format-version': '3' },
        });
        const staged = await catalog.append(stagedTable, [{ id: 1n }], {
          stageOnly: true,
          wapId: 'stage-first',
        });
        const source = staged.metadata.snapshots.at(-1)['snapshot-id'];
        assert.deepEqual(
          await Array.fromAsync((await catalog.openTable(stagedTable)).scan()),
          [],
        );
        const first = await catalog.cherryPick(stagedTable, source);
        assert.equal(first.metadata['current-snapshot-id'], source);
        const second = await catalog.append(stagedTable, [{ id: 2n }], {
          stageOnly: true,
          wapId: 'stage-second',
        });
        const candidate = second.metadata.snapshots.at(-1)['snapshot-id'];
        assert.equal(second.metadata['current-snapshot-id'], source);
        let attempts = 0;
        const racing = await connect({
          async fetch(url, options) {
            if (
              options.method === 'POST' &&
              url.pathname.endsWith('/tables/staged')
            ) {
              attempts++;
              if (attempts === 1) {
                await catalog.append(stagedTable, [{ id: 3n }]);
              }
            }
            return fetch(url, options);
          },
        });
        const committed = await racing.cherryPick(stagedTable, candidate);
        assert.equal(attempts, 2);
        assert.equal(
          committed.metadata.snapshots.at(-1).summary['published-wap-id'],
          'stage-second',
        );
        const current = await catalog.openTable(stagedTable);
        const rows = (
          await Array.fromAsync(current.scan({ lineage: true }))
        ).sort((left, right) => Number(left.id - right.id));
        assert.deepEqual(rows, [
          { id: 1n, _row_id: 0n, _last_updated_sequence_number: 1n },
          { id: 2n, _row_id: 3n, _last_updated_sequence_number: 4n },
          { id: 3n, _row_id: 2n, _last_updated_sequence_number: 3n },
        ]);
        await catalog.dropTable(stagedTable);
      },
    );

    await t.test(
      'retries a stale root stage rejected by the Java v2 catalog',
      async () => {
        const staged = { namespace, name: 'v2-roots' };
        await catalog.createTable(staged, schema, {
          properties: { 'format-version': '2' },
        });
        let attempts = 0;
        const staging = await connect({
          async fetch(url, options) {
            if (
              options.method === 'POST' &&
              url.pathname.endsWith('/tables/v2-roots') &&
              ++attempts === 1
            ) {
              await catalog.append(staged, [{ id: 2n }], { stageOnly: true });
              await catalog.append(staged, [{ id: 3n }], { stageOnly: true });
            }
            return fetch(url, options);
          },
        });
        const result = await staging.append(staged, [{ id: 1n }], {
          stageOnly: true,
        });
        assert.equal(attempts, 2);
        assert.deepEqual(
          result.metadata.snapshots.map(
            (snapshot) => snapshot['sequence-number'],
          ),
          [1n, 2n, 3n],
        );
        await catalog.dropTable(staged);
      },
    );

    await t.test(
      'commits an encrypted v3 snapshot and both keys through the Java catalog',
      async () => {
        const encrypted = { namespace, name: 'encrypted' };
        await catalog.createTable(encrypted, schema, {
          properties: {
            'format-version': '3',
            'encryption.key-id': fixtureMasterKeyId,
            'write.delete.mode': 'merge-on-read',
            'write.update.mode': 'merge-on-read',
          },
        });
        const first = await catalog.append(encrypted, [{ id: 5n }], {
          format: 'avro',
          encryption,
        });
        const firstSnapshot = first.metadata['current-snapshot-id'];
        assert.equal(first.metadata['encryption-keys'].length, 2);
        await Promise.all([
          catalog.append(encrypted, [{ id: 6n }], { encryption }),
          catalog.append(encrypted, [{ id: 7n }], {
            format: 'avro',
            encryption,
          }),
        ]);
        const table = await catalog.openTable(encrypted);
        assert.equal(table.metadata['next-row-id'], 3n);
        assert.equal(table.metadata['encryption-keys'].length, 4);
        assert.equal(
          table.metadata['encryption-keys'].filter(
            (key) => key['encrypted-by-id'] === fixtureMasterKeyId,
          ).length,
          1,
        );
        const tasks = await table.planFiles({ encryption });
        for (const task of tasks) {
          const prefix = await localFileIO.readRange(task.file.path, 0n, 4);
          assert.equal(
            Buffer.from(prefix).toString(),
            task.file.format === 'AVRO' ? 'AGS1' : 'PARE',
          );
        }
        assert.deepEqual(
          await Array.fromAsync(
            table.scan({ encryption, snapshotId: firstSnapshot }),
          ),
          [{ id: 5n }],
        );
        assert.deepEqual(
          (await Array.fromAsync(table.scan({ encryption })))
            .map((row) => row.id)
            .sort(),
          [5n, 6n, 7n],
        );
        let interrupted = false;
        const client = await connect({
          async fetch(url, options) {
            const response = await fetch(url, options);
            if (
              response.ok &&
              options.method === 'POST' &&
              url.pathname.endsWith('/tables/encrypted')
            ) {
              interrupted = true;
              return new Response(
                JSON.stringify({
                  error: {
                    type: 'ServiceUnavailableException',
                    message: 'Reply lost',
                  },
                }),
                { status: 503 },
              );
            }
            return response;
          },
        });
        const overwritten = await client.replacePartitions(
          encrypted,
          [{ id: 9n }],
          { encryption },
        );
        assert.equal(interrupted, true);
        assert.equal(
          overwritten.metadata.snapshots.at(-1).summary['deleted-data-files'],
          '3',
        );
        assert.equal(overwritten.metadata['encryption-keys'].length, 5);
        const latest = await catalog.openTable(encrypted);
        assert.deepEqual(await Array.fromAsync(latest.scan({ encryption })), [
          { id: 9n },
        ]);
        assert.deepEqual(
          await Array.fromAsync(
            latest.scan({ encryption, snapshotId: firstSnapshot }),
          ),
          [{ id: 5n }],
        );
        interrupted = false;
        await client.deleteWhere(
          encrypted,
          { op: 'eq', column: 'id', value: 9n },
          { encryption },
        );
        assert.equal(interrupted, true);
        assert.deepEqual(
          await Array.fromAsync(
            (await catalog.openTable(encrypted)).scan({ encryption }),
          ),
          [],
        );
        await catalog.append(encrypted, [{ id: 10n }, { id: 11n }], {
          encryption,
        });
        const before = await Array.fromAsync(
          (await catalog.openTable(encrypted)).scan({
            encryption,
            lineage: true,
          }),
        );
        interrupted = false;
        await client.compact(encrypted, {
          selection: { rewriteAll: true },
          encryption,
          format: 'avro',
        });
        assert.equal(interrupted, true);
        const compacted = await catalog.openTable(encrypted);
        assert.deepEqual(
          await Array.fromAsync(compacted.scan({ encryption, lineage: true })),
          before,
        );
        assert.equal((await compacted.planFiles({ encryption })).length, 1);
        interrupted = false;
        const changed = await client.updateWhere(
          encrypted,
          { op: 'eq', column: 'id', value: 10n },
          { id: 12n },
          { encryption },
        );
        assert.equal(interrupted, true);
        const fresh = await catalog.openTable(encrypted);
        const freshRows = await Array.fromAsync(
          fresh.scan({ encryption, lineage: true }),
        );
        assert.deepEqual(freshRows.map((row) => row.id).sort(), [11n, 12n]);
        assert.equal(
          freshRows.find((row) => row.id === 12n)._row_id,
          before.find((row) => row.id === 10n)._row_id,
        );
        assert.equal(
          freshRows.find((row) => row.id === 12n)._last_updated_sequence_number,
          changed.metadata['last-sequence-number'],
        );
        const vector = (await fresh.planFiles({ encryption })).flatMap(
          (task) => task.deletes,
        )[0].file;
        assert.equal(
          Buffer.from(
            await localFileIO.readRange(vector.path, 0n, 4),
          ).toString(),
          'AGS1',
        );
        interrupted = false;
        await client.deleteEqual(encrypted, ['id'], [{ id: 11n }], {
          encryption,
          format: 'parquet',
        });
        assert.equal(interrupted, true);
        const final = await catalog.openTable(encrypted);
        const changes = await Array.fromAsync(
          final.scanChanges({
            fromSnapshotExclusive: compacted.metadata['current-snapshot-id'],
            toSnapshot: changed.metadata['current-snapshot-id'],
            encryption,
            columns: ['id'],
            lineage: true,
          }),
        );
        assert.deepEqual(
          changes.map(({ type, row }) => [type, row.id, row._row_id]),
          [
            ['DELETE', 10n, before.find((row) => row.id === 10n)._row_id],
            ['INSERT', 12n, before.find((row) => row.id === 10n)._row_id],
          ],
        );
        assert.deepEqual(await Array.fromAsync(final.scan({ encryption })), [
          { id: 12n },
        ]);
        const keys = (await final.planFiles({ encryption }))
          .flatMap((task) => task.deletes)
          .find((task) => task.file.equalityIds).file;
        assert.equal(
          Buffer.from(await localFileIO.readRange(keys.path, 0n, 4)).toString(),
          'PARE',
        );
        const appends = await Array.fromAsync(
          final.scanAppends({
            encryption,
            fromSnapshotInclusive: firstSnapshot,
            columns: ['id'],
          }),
        );
        assert.deepEqual(
          appends.map((row) => row.id).sort((a, b) => Number(a - b)),
          [5n, 6n, 7n, 10n, 11n],
        );
        const rows = await Array.fromAsync(
          final.scan({ encryption, lineage: true }),
        );
        const rewritten = await catalog.rewriteManifests(encrypted, {
          encryption,
        });
        assert.equal(
          rewritten.metadata.snapshots.at(-1).summary['manifests-created'],
          '1',
        );
        assert.ok(rewritten.metadata.snapshots.at(-1)['key-id']);
        const planned = await catalog.openTable(encrypted);
        assert.deepEqual(
          await Array.fromAsync(planned.scan({ encryption, lineage: true })),
          rows,
        );
        await catalog.dropTable(encrypted);
      },
    );
    await t.test(
      'publishes v1, v2, and v3 schema and row transactions in one catalog commit',
      async () => {
        for (const version of [1, 2, 3]) {
          const target = { namespace, name: `transaction-v${version}` };
          await catalog.createTable(target, schema, {
            properties: { 'format-version': String(version), owner: 'old' },
          });
          const base = await catalog.append(target, [{ id: 1n }]);
          const before = base.metadata['current-snapshot-id'];
          let appended;
          let requests = 0;
          const observed = await connect({
            async fetch(url, options) {
              if (
                options.method === 'POST' &&
                url.pathname.endsWith('/tables/' + target.name)
              ) {
                requests++;
              }
              return fetch(url, options);
            },
          });
          const outcome = await observed.transaction(target, async (tx) => {
            tx.updateSchema({
              ...schema,
              fields: [
                ...schema.fields,
                { id: 2, name: 'region', type: 'string', required: false },
              ],
            });
            await tx.append([{ id: 2n, region: 'west' }], { format: 'avro' });
            appended = tx.table.metadata['current-snapshot-id'];
            await tx.deleteWhere({ op: 'eq', column: 'id', value: 1n });
            tx.updateProperties({ lifecycle: 'active' }, ['owner']);
            assert.deepEqual(await Array.fromAsync(tx.table.scan()), [
              { id: 2n, region: 'west' },
            ]);
            const visible = await catalog.openTable(target);
            assert.equal(visible.metadataLocation, base.metadataLocation);
            assert.deepEqual(await Array.fromAsync(visible.scan()), [
              { id: 1n },
            ]);
          });
          assert.equal(requests, 1);
          assert.equal(outcome.metadata['current-schema-id'], 1);
          assert.equal(outcome.metadata.properties.lifecycle, 'active');
          assert.equal(outcome.metadata.properties.owner, undefined);
          assert.deepEqual(
            outcome.metadata['snapshot-log'].map(
              (entry) => entry['snapshot-id'],
            ),
            [before, outcome.metadata['current-snapshot-id']],
          );
          const published = await catalog.openTable(target);
          assert.deepEqual(await Array.fromAsync(published.scan()), [
            { id: 2n, region: 'west' },
          ]);
          assert.equal(
            (await Array.fromAsync(published.scan({ snapshotId: appended })))
              .length,
            2,
          );
          assert.deepEqual(await Array.fromAsync(catalog.scan(target)), [
            { id: 2n, region: 'west' },
          ]);
          assert.deepEqual(
            await Array.fromAsync(catalog.scan(target, { snapshotId: before })),
            [{ id: 1n }],
          );
          if (version === 3) {
            const lineage = await Array.fromAsync(
              published.scan({ lineage: true }),
            );
            assert.deepEqual(
              await Array.fromAsync(
                catalog.scan(target, { planning: 'server', lineage: true }),
              ),
              lineage,
            );
            assert.deepEqual(
              await Array.fromAsync(
                catalog.scan(target, { planning: 'client', lineage: true }),
              ),
              lineage,
            );
            const historical = { snapshotId: before, lineage: true };
            assert.deepEqual(
              await Array.fromAsync(
                catalog.scan(target, { ...historical, planning: 'server' }),
              ),
              await Array.fromAsync(published.scan(historical)),
            );
            await catalog.transaction(target, (tx) =>
              tx.updateProperties({ 'write.delete.mode': 'merge-on-read' }),
            );
            await catalog.append(target, [
              { id: 3n, region: 'east' },
              { id: 4n, region: 'north' },
            ]);
            await catalog.deleteWhere(target, {
              op: 'eq',
              column: 'id',
              value: 3n,
            });
            const plan = await catalog.planTableScan(target);
            assert.ok(
              plan.tasks.some((task) =>
                task.deletes.some(({ file }) => file.format === 'PUFFIN'),
              ),
            );
            assert.deepEqual(
              (await Array.fromAsync(catalog.scan(target, { columns: ['id'] })))
                .map((row) => row.id)
                .sort(),
              [2n, 4n],
            );
          }
          await catalog.dropTable(target);
        }
      },
    );

    await t.test(
      'commits REST table evolution and uses staged metadata for Parquet writes',
      async (subtest) => {
        const target = { namespace, name: 'rest-evolution' };
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '1', owner: 'old' },
        });
        subtest.after(() => catalog.dropTable(target));
        const original = await catalog.append(target, [{ id: 1n }], {
          format: 'parquet',
        });
        const oldSnapshot = original.metadata['current-snapshot-id'];
        const v2 = await catalog.upgrade(target, 2);
        assert.equal(v2.metadata['format-version'], 2);
        assert.equal(
          (await catalog.upgrade(target, 2)).metadataLocation,
          v2.metadataLocation,
        );
        assert.equal(
          (await catalog.updateProperties(target, { state: 'live' }, ['owner']))
            .metadata.properties.owner,
          undefined,
        );

        const withRegion = {
          ...schema,
          fields: [
            ...schema.fields,
            { id: 2, name: 'region', type: 'string', required: false },
          ],
        };
        const evolved = await catalog.updateSchema(target, withRegion);
        assert.equal(evolved.metadata['current-schema-id'], 1);
        assert.equal(
          (await catalog.updateSchema(target, withRegion)).metadataLocation,
          evolved.metadataLocation,
        );
        const ascending = [
          {
            'source-id': 1,
            transform: 'identity',
            direction: 'asc',
            'null-order': 'nulls-last',
          },
        ];
        const sorted = await catalog.updateSortOrder(target, ascending);
        assert.equal(sorted.metadata['default-sort-order-id'], 1);
        assert.equal(
          (await catalog.updateSortOrder(target, ascending)).metadataLocation,
          sorted.metadataLocation,
        );
        const unsorted = await catalog.updateSortOrder(target, []);
        assert.equal(unsorted.metadata['default-sort-order-id'], 0);
        const restored = await catalog.updateSortOrder(target, ascending);
        assert.equal(restored.metadata['default-sort-order-id'], 1);
        assert.equal(
          restored.metadata['sort-orders'].length,
          sorted.metadata['sort-orders'].length,
        );

        const commits = [];
        const observed = await connect({
          async fetch(url, options) {
            if (
              options.method === 'POST' &&
              url.pathname.endsWith('/tables/' + target.name)
            ) {
              commits.push(parseIcebergJson(options.body));
            }
            return fetch(url, options);
          },
        });
        const result = await observed.transaction(target, async (tx) => {
          tx.upgrade(3);
          tx.updatePartitionSpec([
            { 'source-id': 2, transform: 'identity', name: 'region' },
          ]);
          tx.updateSortOrder([{ ...ascending[0], direction: 'desc' }]);
          assert.equal(tx.table.metadata['format-version'], 3);
          assert.equal(tx.table.metadata['default-spec-id'], 1);
          assert.equal(tx.table.metadata['default-sort-order-id'], 2);
          assert.equal(
            (await catalog.loadTableMetadata(target)).metadataLocation,
            restored.metadataLocation,
          );
          await tx.append(
            [
              { id: 3n, region: 'west' },
              { id: 2n, region: 'west' },
            ],
            { format: 'parquet', sortedInput: true },
          );
        });
        assert.deepEqual(
          commits.map((commit) =>
            commit.updates.map((update) => update.action),
          ),
          [
            [
              'upgrade-format-version',
              'add-spec',
              'set-default-spec',
              'add-sort-order',
              'set-default-sort-order',
              'add-snapshot',
              'set-snapshot-ref',
            ],
          ],
        );
        assert.ok(
          commits[0].requirements.some(
            (requirement) =>
              requirement.type === 'assert-last-assigned-partition-id' &&
              requirement['last-assigned-partition-id'] === 999,
          ),
        );
        assert.equal(result.metadata['format-version'], 3);
        assert.equal(result.metadata['next-row-id'], 3n);
        await assert.rejects(catalog.upgrade(target, 2), /Cannot downgrade/);
        assert.deepEqual(
          await Array.fromAsync(
            catalog.scan(target, { snapshotId: oldSnapshot }),
          ),
          [{ id: 1n }],
        );
        const west = await Array.fromAsync(
          catalog.scan(target, {
            planning: 'client',
            where: { op: 'eq', column: 'region', value: 'west' },
          }),
        );
        assert.deepEqual(west, [
          { id: 3n, region: 'west' },
          { id: 2n, region: 'west' },
        ]);
        const lineage = await Array.fromAsync(
          catalog.scan(target, { planning: 'client', lineage: true }),
        );
        assert.deepEqual(lineage.map((row) => row._row_id).sort(), [
          0n,
          1n,
          2n,
        ]);
      },
    );

    await t.test(
      'removes an orphan without changing the Java REST table or its retained files',
      async (subtest) => {
        const target = { namespace, name: 'orphan-cleanup' };
        await catalog.createTable(target, schema);
        subtest.after(() => catalog.dropTable(target));
        const committed = await catalog.append(target, [{ id: 1n }], {
          format: 'parquet',
        });
        const directory = fileURLToPath(committed.metadata.location);
        const orphan = join(directory, 'data', 'uncommitted.parquet');
        const currentFiles = await Array.fromAsync(
          catalog.scanMetadata(target, 'data_files'),
        );
        const old = new Date('2020-01-01T00:00:00Z');
        await writeFile(orphan, 'orphan');
        await Promise.all(
          [
            orphan,
            ...currentFiles.map((file) => fileURLToPath(file.file_path)),
          ].map((path) => utimes(path, old, old)),
        );
        assert.deepEqual((await catalog.removeOrphanFiles(target)).candidates, [
          pathToFileURL(orphan).href,
        ]);
        const result = await catalog.removeOrphanFiles(target, {
          dryRun: false,
          trustedLocation: directory,
        });
        assert.deepEqual(result.deleted, [pathToFileURL(orphan).href]);
        await assert.rejects(access(orphan), { code: 'ENOENT' });
        assert.equal(
          (await catalog.loadTableMetadata(target)).metadataLocation,
          committed.metadataLocation,
        );
        assert.deepEqual(await Array.fromAsync(catalog.scan(target)), [
          { id: 1n },
        ]);
      },
    );

    await t.test(
      'removes full files on REST branches and transactions and scans the resulting row changes',
      async (subtest) => {
        const target = { namespace, name: 'rest-remove-files' };
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '3' },
        });
        subtest.after(() => catalog.dropTable(target));
        await catalog.append(target, [{ id: 1n }, { id: 2n }], {
          format: 'parquet',
        });
        const [first] = await (await catalog.openTable(target)).planFiles();
        await catalog.append(target, [{ id: 3n }], { format: 'parquet' });
        const deleted = await catalog.deletePositions(target, [
          { path: first.file.path, position: 0n },
        ]);
        const before = deleted.metadata['current-snapshot-id'];
        const mainFiles = await (await catalog.openTable(target)).planFiles();
        const second = mainFiles.find(
          (task) => task.file.path !== first.file.path,
        );
        assert.ok(second);
        const [vector] = mainFiles.find(
          (task) => task.file.path === first.file.path,
        ).deletes;
        assert.ok(vector);
        assert.equal(
          (await catalog.removeFiles(target, [])).metadataLocation,
          deleted.metadataLocation,
        );
        await assert.rejects(
          catalog.removeFiles(target, ['file:///not-live.parquet']),
          /No live data file/,
        );

        await catalog.setRef(target, 'audit', before, 'branch');
        const removed = await catalog.removeFiles(
          target,
          [first.file.path, first.file.path],
          { branch: 'audit' },
        );
        const branchHead = removed.metadata.refs.audit['snapshot-id'];
        const snapshot = removed.metadata.snapshots.find(
          (item) => item['snapshot-id'] === branchHead,
        );
        assert.equal(snapshot.summary['deleted-data-files'], '1');
        assert.equal(snapshot.summary['removed-delete-files'], '1');
        assert.equal(removed.metadata['current-snapshot-id'], before);
        assert.deepEqual(
          await Array.fromAsync(
            catalog.scanChanges(target, {
              branch: 'audit',
              fromSnapshotExclusive: before,
              toSnapshot: branchHead,
              lineage: true,
            }),
          ),
          [
            {
              type: 'DELETE',
              snapshotId: branchHead,
              ordinal: 0,
              row: { id: 2n, _row_id: 1n, _last_updated_sequence_number: 1n },
            },
          ],
        );
        assert.deepEqual(
          await Array.fromAsync(
            catalog.scan(target, { ref: 'audit', planning: 'client' }),
          ),
          [{ id: 3n }],
        );
        await access(fileURLToPath(first.file.path));
        await access(fileURLToPath(vector.file.path));

        const result = await catalog.transaction(target, async (tx) => {
          await tx.removeFiles([second.file.path]);
          assert.deepEqual(await Array.fromAsync(tx.table.scan()), [
            { id: 2n },
          ]);
          await tx.append([{ id: 4n }], { format: 'parquet' });
          assert.equal(
            (await catalog.loadTableMetadata(target)).metadataLocation,
            removed.metadataLocation,
          );
        });
        assert.equal(
          result.metadata['snapshot-log'].at(-1)['snapshot-id'],
          result.metadata['current-snapshot-id'],
        );
        const rows = await Array.fromAsync(
          catalog.scan(target, { planning: 'client' }),
        );
        assert.deepEqual(rows.map((row) => row.id).sort(), [2n, 4n]);
        const historical = await Array.fromAsync(
          catalog.scan(target, { snapshotId: before, planning: 'client' }),
        );
        assert.deepEqual(historical.map((row) => row.id).sort(), [2n, 3n]);
      },
    );

    await t.test(
      'creates v1, v2, and v3 tables with Parquet rows in one REST catalog commit',
      async () => {
        for (const version of [1, 2, 3]) {
          const target = { namespace, name: 'atomic-create-v' + version };
          const commits = [];
          const observed = await connect({
            async fetch(url, request) {
              if (
                request.method === 'POST' &&
                url.pathname.endsWith('/tables/' + target.name)
              ) {
                commits.push(parseIcebergJson(request.body));
              }
              return fetch(url, request);
            },
          });
          const result = await observed.createTransaction(
            target,
            {
              schema,
              properties: {
                'format-version': String(version),
                owner: 'initial',
              },
              partitionSpec: {
                'spec-id': 0,
                fields: [
                  {
                    'source-id': 1,
                    'field-id': 1000,
                    name: 'id_bucket',
                    transform: 'bucket[4]',
                  },
                ],
              },
              sortOrder: {
                'order-id': 1,
                fields: [
                  {
                    'source-id': 1,
                    transform: 'identity',
                    direction: 'desc',
                    'null-order': 'nulls-last',
                  },
                ],
              },
            },
            async (tx) => {
              assert.equal(tx.table.metadataLocation, undefined);
              assert.deepEqual(
                await Array.fromAsync(
                  tx.table.scanMetadata('metadata_log_entries'),
                ),
                [],
              );
              assert.equal(await catalog.tableExists(target), false);
              tx.updateProperties({ owner: 'published' });
              await tx.append([{ id: 1n }, { id: 2n }], { format: 'parquet' });
              assert.deepEqual(
                (await Array.fromAsync(tx.table.scan()))
                  .map((row) => row.id)
                  .sort(),
                [1n, 2n],
              );
              assert.equal(await catalog.tableExists(target), false);
            },
          );
          try {
            assert.ok(result.metadataLocation);
            assert.equal(result.metadata['format-version'], version);
            assert.equal(result.metadata.properties.owner, 'published');
            assert.equal(result.metadata['default-sort-order-id'], 1);
            assert.equal(commits.length, 1);
            assert.deepEqual(commits[0].requirements, [
              { type: 'assert-create' },
            ]);
            assert.deepEqual(
              commits[0].updates.map((update) => update.action),
              [
                'assign-uuid',
                'upgrade-format-version',
                'add-schema',
                'set-current-schema',
                'add-spec',
                'set-default-spec',
                'add-sort-order',
                'set-default-sort-order',
                'set-location',
                'set-properties',
                'set-properties',
                'add-snapshot',
                'set-snapshot-ref',
              ],
            );
            assert.deepEqual(
              (
                await Array.fromAsync(
                  catalog.scan(target, { planning: 'client' }),
                )
              )
                .map((row) => row.id)
                .sort(),
              [1n, 2n],
            );
          } finally {
            await catalog.dropTable(target);
          }
        }
      },
    );

    await t.test(
      'cleans staged REST creation files on abort or a competing create',
      async () => {
        for (const competing of [false, true]) {
          const target = {
            namespace,
            name: competing ? 'atomic-create-conflict' : 'atomic-create-abort',
          };
          let paths;
          const cancelled = new Error('Cancel staged creation');
          await assert.rejects(
            catalog.createTransaction(target, { schema }, async (tx) => {
              await tx.append([{ id: 1n }], { format: 'parquet' });
              const [file] = await tx.table.planFiles();
              const [snapshot] = tx.table.metadata.snapshots;
              paths = [file.file.path, snapshot['manifest-list']];
              if (competing) {
                await catalog.createTable(target, schema);
              } else {
                throw cancelled;
              }
            }),
            (error) =>
              competing
                ? error instanceof RestCatalogError && error.status === 409
                : error === cancelled,
          );
          assert.equal(await catalog.tableExists(target), competing);
          for (const path of paths) {
            await assert.rejects(access(fileURLToPath(path)), {
              code: 'ENOENT',
            });
          }
          if (competing) {
            assert.deepEqual(await Array.fromAsync(catalog.scan(target)), []);
            await catalog.dropTable(target);
          }
        }
      },
    );

    await t.test(
      'recovers a staged REST creation after the commit response is lost',
      async (subtest) => {
        const target = { namespace, name: 'atomic-create-lost-response' };
        let commits = 0;
        const observed = await connect({
          async fetch(url, request) {
            const response = await fetch(url, request);
            if (
              response.ok &&
              request.method === 'POST' &&
              url.pathname.endsWith('/tables/' + target.name)
            ) {
              commits++;
              throw new TypeError('Lost create commit response');
            }
            return response;
          },
        });
        const created = await observed.createTransaction(
          target,
          { schema },
          async (tx) => {
            await tx.append([{ id: 1n }], { format: 'parquet' });
          },
        );
        subtest.after(() => catalog.dropTable(target));
        assert.equal(commits, 1);
        assert.equal(
          created.metadataLocation,
          (await catalog.loadTableMetadata(target)).metadataLocation,
        );
        assert.deepEqual(await Array.fromAsync(catalog.scan(target)), [
          { id: 1n },
        ]);
      },
    );

    await t.test(
      'replaces v1, v2 and v3 tables atomically while retaining older snapshots and refs',
      async () => {
        for (const version of [1, 2, 3]) {
          const target = { namespace, name: 'atomic-replace-v' + version };
          await catalog.createTable(target, schema, {
            properties: { 'format-version': String(version), owner: 'initial' },
          });
          try {
            const old = await catalog.append(target, [{ id: 1n }]);
            const original = old.metadata['current-snapshot-id'];
            if (version === 1) {
              await assert.rejects(
                catalog.setRef(target, 'archive', original, 'tag'),
                { icebergCode: 'UNSUPPORTED_FEATURE' },
              );
              await catalog.commitTable({
                identifier: target,
                requirements: [{
                  type: 'assert-table-uuid',
                  uuid: old.metadata['table-uuid'],
                }],
                updates: [{
                  action: 'set-snapshot-ref',
                  'ref-name': 'archive',
                  type: 'tag',
                  'snapshot-id': original,
                }],
              });
            } else {
              await catalog.setRef(target, 'archive', original, 'tag');
            }
            const base = await catalog.loadTableMetadata(target);
            const commits = [];
            const replacement = await connect({
              properties: {
                'table-default.source': 'catalog',
                'table-override.owner': 'catalog',
              },
              async fetch(url, request) {
                if (
                  request.method === 'POST' &&
                  url.pathname.endsWith('/tables/' + target.name)
                ) {
                  commits.push(parseIcebergJson(request.body));
                }
                return fetch(url, request);
              },
            });
            const proposal = {
              ...schema,
              fields: [
                { ...schema.fields[0], id: 77 },
                { id: 88, name: 'label', type: 'string', required: false },
              ],
            };
            const result = await replacement.replaceTransaction(
              target,
              {
                schema: proposal,
                properties: { owner: 'caller' },
                partitionSpec: {
                  'spec-id': 0,
                  fields: [
                    {
                      'source-id': 88,
                      'field-id': 1000,
                      name: 'label',
                      transform: 'identity',
                    },
                  ],
                },
                sortOrder: {
                  'order-id': 1,
                  fields: [
                    {
                      'source-id': 77,
                      transform: 'identity',
                      direction: 'desc',
                      'null-order': 'nulls-last',
                    },
                  ],
                },
              },
              async (tx) => {
                assert.equal(tx.table.metadataLocation, base.metadataLocation);
                assert.equal(
                  tx.table.metadata['table-uuid'],
                  base.metadata['table-uuid'],
                );
                assert.deepEqual(
                  tx.table.schema.fields.map((field) => field.id),
                  [1, 2],
                );
                assert.deepEqual(await Array.fromAsync(tx.table.scan()), []);
                assert.deepEqual(await Array.fromAsync(catalog.scan(target)), [
                  { id: 1n },
                ]);
                await tx.append([{ id: 2n, label: 'new' }]);
                assert.deepEqual(await Array.fromAsync(tx.table.scan()), [
                  { id: 2n, label: 'new' },
                ]);
                assert.deepEqual(await Array.fromAsync(catalog.scan(target)), [
                  { id: 1n },
                ]);
              },
            );
            assert.equal(commits.length, 1);
            const { updates, requirements } = commits[0];
            assert.equal(updates[0].action, 'remove-snapshot-ref');
            assert.equal(
              updates.some(
                (update) =>
                  update.action === 'assign-uuid' ||
                  update.action === 'remove-snapshots',
              ),
              false,
            );
            assert.ok(
              requirements.some(
                (requirement) =>
                  requirement.type === 'assert-ref-snapshot-id' &&
                  requirement.ref === 'main' &&
                  BigInt(requirement['snapshot-id']) === original,
              ),
            );
            assert.equal(
              result.metadata['table-uuid'],
              base.metadata['table-uuid'],
            );
            assert.equal(result.metadata['format-version'], version);
            assert.equal(result.metadata.properties.owner, 'catalog');
            assert.equal(result.metadata.properties.source, 'catalog');
            assert.equal(result.metadata.refs.archive['snapshot-id'], original);
            assert.equal(
              selectSnapshot(result.metadata)['parent-snapshot-id'],
              undefined,
            );
            assert.deepEqual(await Array.fromAsync(catalog.scan(target)), [
              { id: 2n, label: 'new' },
            ]);
            assert.deepEqual(
              await Array.fromAsync(
                catalog.scan(target, { snapshotId: original }),
              ),
              [{ id: 1n }],
            );
            if (version === 3) {
              const empty = await replacement.replaceTransaction(
                target,
                { schema: proposal },
                () => {},
              );
              assert.equal(selectSnapshot(empty.metadata), undefined);
              assert.equal(
                empty.metadata.refs.archive['snapshot-id'],
                original,
              );
            }
          } finally {
            await catalog.dropTable(target);
          }
        }
      },
    );

    await t.test(
      'creates or replaces on Java REST and reconciles a lost response without rerunning the callback',
      async (subtest) => {
        const target = { namespace, name: 'create-or-replace' };
        await assert.rejects(
          catalog.replaceTransaction(target, { schema }, () =>
            assert.fail('missing table callback'),
          ),
          { status: 404 },
        );
        const created = await catalog.createOrReplaceTransaction(
          target,
          { schema },
          async (tx) => {
            assert.equal(tx.table.metadataLocation, undefined);
            await tx.append([{ id: 1n }]);
          },
        );
        subtest.after(() => catalog.dropTable(target));
        const replacing = await connect({
          async fetch(url, request) {
            const response = await fetch(url, request);
            if (
              request.method === 'POST' &&
              url.pathname.endsWith('/tables/' + target.name) &&
              response.ok
            ) {
              throw new TypeError('Lost replacement commit response');
            }
            return response;
          },
        });
        let callbacks = 0;
        const result = await replacing.createOrReplaceTransaction(
          target,
          { schema },
          async (tx) => {
            callbacks++;
            assert.equal(tx.table.metadataLocation, created.metadataLocation);
            await tx.append([{ id: 2n }]);
          },
        );
        assert.equal(callbacks, 1);
        assert.equal(
          result.metadataLocation,
          (await catalog.loadTableMetadata(target)).metadataLocation,
        );
        assert.deepEqual(await Array.fromAsync(catalog.scan(target)), [
          { id: 2n },
        ]);
      },
    );

    await t.test(
      'cleans staged REST replacement files when a concurrent append moves main',
      async (subtest) => {
        const target = { namespace, name: 'replace-conflict' };
        await catalog.createTable(target, schema);
        subtest.after(() => catalog.dropTable(target));
        await catalog.append(target, [{ id: 1n }]);
        const replacing = await connect({
          async fetch(url, request) {
            if (
              request.method === 'POST' &&
              url.pathname.endsWith('/tables/' + target.name)
            ) {
              await catalog.append(target, [{ id: 3n }]);
            }
            return fetch(url, request);
          },
        });
        let stagedPaths = [];
        await assert.rejects(
          replacing.replaceTransaction(target, { schema }, async (tx) => {
            await tx.append([{ id: 2n }]);
            const [file] = await tx.table.planFiles();
            stagedPaths = [
              file.file.path,
              selectSnapshot(tx.table.metadata)['manifest-list'],
            ];
          }),
          { status: 409 },
        );
        assert.ok(stagedPaths.length > 0);
        for (const path of stagedPaths) {
          await assert.rejects(access(fileURLToPath(path)), { code: 'ENOENT' });
        }
        const rows = await Array.fromAsync(catalog.scan(target));
        assert.deepEqual(rows.map(({ id }) => id).sort(), [1n, 3n]);
      },
    );

    await t.test(
      'rejects a stale v2 table replacement after an unattached snapshot has been committed',
      async (subtest) => {
        const target = { namespace, name: 'replace-staged-conflict' };
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '2' },
        });
        subtest.after(() => catalog.dropTable(target));
        const original = await catalog.append(target, [{ id: 1n }]);
        let stagedPaths = [];
        await assert.rejects(
          catalog.replaceTransaction(target, { schema }, async (tx) => {
            await tx.append([{ id: 2n }]);
            const [file] = await tx.table.planFiles();
            stagedPaths = [
              file.file.path,
              selectSnapshot(tx.table.metadata)['manifest-list'],
            ];
            await catalog.append(target, [{ id: 3n }], { stageOnly: true });
          }),
          CommitConflictError,
        );
        assert.ok(stagedPaths.length > 0);
        for (const path of stagedPaths) {
          await assert.rejects(access(fileURLToPath(path)), { code: 'ENOENT' });
        }
        const unchanged = await catalog.loadTableMetadata(target);
        assert.equal(
          unchanged.metadata['current-snapshot-id'],
          original.metadata['current-snapshot-id'],
        );
        assert.deepEqual(
          unchanged.metadata.snapshots.map(
            (snapshot) => snapshot['sequence-number'],
          ),
          [1n, 2n],
        );
      },
    );

    await t.test(
      'publishes merged v3 manifests through a REST transaction and preserves older snapshots',
      async (subtest) => {
        const target = { namespace, name: 'automatic-manifest-merge' };
        await catalog.createTable(target, schema, {
          properties: {
            'format-version': '3',
            'commit.manifest.min-count-to-merge': '2',
            'write.manifest.compression-codec': 'uncompressed',
          },
        });
        subtest.after(() => catalog.dropTable(target));
        const initial = await catalog.append(target, [{ id: 1n }]);
        const outcome = await catalog.transaction(target, async (tx) => {
          await tx.append([{ id: 2n }]);
          await tx.append([{ id: 3n }]);
          const [manifest] = await loadSnapshotManifests(
            localFileIO,
            selectSnapshot(tx.table.metadata),
            tx.table.metadata,
          );
          assert.equal(manifest.addedFilesCount, 1);
          assert.equal(manifest.existingFilesCount, 2);
        });
        const table = await catalog.openTable(target);
        assert.equal(
          outcome.metadata['current-snapshot-id'],
          table.metadata['current-snapshot-id'],
        );
        assert.equal(outcome.metadata['next-row-id'], 6n);
        const list = await loadSnapshotManifests(
          localFileIO,
          selectSnapshot(table.metadata),
          table.metadata,
        );
        assert.equal(list.length, 1);
        assert.equal(list[0].minSequenceNumber, 1n);
        assert.equal(
          decodeAvro(await localFileIO.read(list[0].path)).metadata[
            'avro.codec'
          ].toString(),
          'null',
        );
        const rows = await Array.fromAsync(
          table.scan({ columns: ['id'], lineage: true }),
        );
        assert.deepEqual(
          rows
            .sort((left, right) => Number(left.id - right.id))
            .map((row) => [
              row.id,
              row._row_id,
              row._last_updated_sequence_number,
            ]),
          [
            [1n, 0n, 1n],
            [2n, 1n, 2n],
            [3n, 3n, 3n],
          ],
        );
        assert.deepEqual(
          await Array.fromAsync(
            table.scan({
              columns: ['id'],
              snapshotId: initial.metadata['current-snapshot-id'],
            }),
          ),
          [{ id: 1n }],
        );
        assert.equal((await catalog.planTableScan(target)).tasks.length, 3);
      },
    );

    await t.test(
      'publishes multi-table REST drafts and guards read-only tables',
      async () => {
        const orders = { namespace, name: 'batch_orders' };
        const ledger = { namespace, name: 'batch_ledger' };
        const rates = { namespace, name: 'batch_rates' };
        await catalog.createTable(orders, schema, {
          properties: { 'format-version': '3' },
        });
        await catalog.createTable(ledger, schema, {
          properties: { 'format-version': '1' },
        });
        await catalog.createTable(rates, schema, {
          properties: { 'format-version': '2' },
        });
        const ratesBefore = await catalog.append(rates, [{ id: 7n }]);
        await catalog.setRef(
          rates,
          'rates_tag',
          ratesBefore.metadata['current-snapshot-id'],
          'tag',
        );
        const ids = [ledger, rates, orders];
        const before = await Promise.all(
          ids.map((id) => catalog.loadTableMetadata(id)),
        );
        const requests = [];
        const stagedFiles = new Set();
        const client = await connect({
          async fetch(url, options) {
            if (
              options.method === 'POST' &&
              url.pathname.endsWith('/transactions/commit')
            ) {
              requests.push(parseIcebergJson(options.body));
            }
            return fetch(url, options);
          },
          fileIO: () => ({
            ...localFileIO,
            async write(path, bytes) {
              await localFileIO.write(path, bytes);
              stagedFiles.add(path);
            },
          }),
        });
        let saved;
        const results = await client.transaction(ids, async (tx) => {
          saved = tx;
          const [{ id: rate }] = await Array.fromAsync(
            tx.table(rates).table.scan(),
          );
          const draft = tx.table(orders);
          draft.updateSchema({
            ...schema,
            fields: [
              ...schema.fields,
              { id: 2, name: 'rate', type: 'long', required: false },
            ],
          });
          await draft.append([{ id: 1n, rate }]);
          await tx.table(ledger).append([{ id: 2n }], { format: 'avro' });
          assert.deepEqual(await Array.fromAsync(draft.table.scan()), [
            { id: 1n, rate: 7n },
          ]);
          const visible = await Promise.all(
            ids.map((id) => catalog.loadTableMetadata(id)),
          );
          assert.deepEqual(
            visible.map((table) => table.metadataLocation),
            before.map((table) => table.metadataLocation),
          );
        });
        assert.throws(() => saved.table(orders), /transaction is closed/);
        assert.equal(requests.length, 1);
        const changes = requests[0]['table-changes'];
        assert.deepEqual(
          changes.map((change) => change.identifier),
          ids,
        );
        assert.deepEqual(changes[1].updates, []);
        assert.deepEqual(
          changes[1].requirements
            .filter(
              (requirement) => requirement.type === 'assert-ref-snapshot-id',
            )
            .map((requirement) => requirement.ref)
            .sort(),
          ['main', 'rates_tag'],
        );
        assert.deepEqual(
          results.map((table) => table.metadata['table-uuid']),
          before.map((table) => table.metadata['table-uuid']),
        );
        assert.equal(results[1].metadataLocation, before[1].metadataLocation);
        assert.deepEqual(
          await Array.fromAsync((await catalog.openTable(orders)).scan()),
          [{ id: 1n, rate: 7n }],
        );
        assert.deepEqual(
          await Array.fromAsync((await catalog.openTable(ledger)).scan()),
          [{ id: 2n }],
        );

        stagedFiles.clear();
        await assert.rejects(
          client.transaction(ids, async (tx) => {
            await tx.table(orders).append([{ id: 3n, rate: 7n }]);
            await tx.table(ledger).append([{ id: 4n }]);
            await catalog.append(rates, [{ id: 8n }]);
          }, { retries: 0 }),
          (error) => error instanceof RestCatalogError && error.status === 409,
        );
        assert.equal(requests.length, 2);
        assert.ok(stagedFiles.size >= 6);
        await Promise.all(
          [...stagedFiles].map((path) =>
            assert.rejects(localFileIO.read(path), { code: 'ENOENT' }),
          ),
        );
        const unchanged = await Promise.all(
          [ledger, orders].map((id) => catalog.loadTableMetadata(id)),
        );
        assert.deepEqual(
          unchanged.map((table) => table.metadataLocation),
          [results[0].metadataLocation, results[2].metadataLocation],
        );
        for (const id of ids) {
          await catalog.dropTable(id);
        }
      },
    );

    await t.test(
      'recovers an acknowledged multi-table REST commit after the response is lost',
      async () => {
        const ids = ['batch_recover_left', 'batch_recover_right'].map(
          (name) => ({ namespace, name }),
        );
        for (const id of ids) {
          await catalog.createTable(id, schema, {
            properties: { 'format-version': '3' },
          });
        }
        let requests = 0;
        const lost = await connect({
          async fetch(url, options) {
            const response = await fetch(url, options);
            if (url.pathname.endsWith('/transactions/commit')) {
              requests++;
              assert.equal(response.status, 204);
              throw new TypeError('lost transaction response');
            }
            return response;
          },
        });
        let visits = 0;
        const actual = await lost.transaction(ids, async (tx) => {
          visits++;
          await tx.table(ids[0]).append([{ id: 10n }]);
          await tx.table(ids[1]).append([{ id: 20n }], { format: 'avro' });
          tx.table(ids[1]).updateProperties({ recovered: 'yes' });
        });
        assert.equal(visits, 1);
        assert.equal(requests, 1);
        assert.equal(actual[1].metadata.properties.recovered, 'yes');
        const tables = await Promise.all(
          ids.map((id) => catalog.openTable(id)),
        );
        assert.deepEqual(
          tables.map((table) => table.metadataLocation),
          actual.map((table) => table.metadataLocation),
        );
        assert.deepEqual(
          await Promise.all(
            tables.map((table) => Array.fromAsync(table.scan())),
          ),
          [[{ id: 10n }], [{ id: 20n }]],
        );
        for (const id of ids) {
          await catalog.dropTable(id);
        }
      },
    );

    await t.test(
      'publishes migrated column settings with a REST schema update and append',
      async () => {
        const target = { namespace, name: 'column_properties' };
        const details = {
          id: 2,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 3, name: 'code', type: 'int', required: false }],
          },
        };
        const column = 'write.parquet.bloom-filter-enabled.column.';
        const metrics = 'write.metadata.metrics.column.';
        const properties = {
          'format-version': '3',
          [column + 'id']: 'true',
          [column + 'details.code']: 'true',
          [metrics + 'details.code']: 'none',
          'write.parquet.bloom-filter-max-bytes': '512',
        };
        await catalog.createTable(
          target,
          { ...schema, fields: [...schema.fields, details] },
          {
            properties,
          },
        );
        const before = await catalog.openTable(target);
        const commits = [];
        const observed = await connect({
          async fetch(url, options) {
            if (
              options.method === 'POST' &&
              url.pathname.endsWith('/tables/' + target.name)
            ) {
              commits.push(parseIcebergJson(options.body));
            }
            return fetch(url, options);
          },
        });
        const input = { reading: 7n, info: { code: 8 }, id: 9n };
        const moved = {
          [column + 'reading']: 'true',
          [column + 'info.code']: 'true',
          [metrics + 'info.code']: 'none',
        };
        const retired = [
          column + 'id',
          column + 'details.code',
          metrics + 'details.code',
        ];
        const outcome = await observed.transaction(target, async (tx) => {
          const current = tx.table.schema;
          tx.updateSchema({
            ...current,
            fields: [
              { ...current.fields[0], name: 'reading' },
              { ...current.fields[1], name: 'info' },
              { id: 4, name: 'id', type: 'long', required: false },
            ],
          });
          for (const [key, value] of Object.entries(moved)) {
            assert.equal(tx.table.metadata.properties[key], value);
          }
          for (const key of retired) {
            assert.equal(tx.table.metadata.properties[key], undefined);
          }
          await tx.append([input], { format: 'parquet' });
          const visible = await catalog.openTable(target);
          assert.equal(visible.metadataLocation, before.metadataLocation);
          assert.deepEqual(
            visible.metadata.properties,
            before.metadata.properties,
          );
        });
        assert.equal(commits.length, 1);
        const { updates } = commits[0];
        assert.ok(
          updates.some((update) => update.action === 'set-current-schema'),
        );
        assert.deepEqual(
          updates.find((update) => update.action === 'set-properties').updates,
          moved,
        );
        assert.deepEqual(
          new Set(
            updates.find((update) => update.action === 'remove-properties')
              .removals,
          ),
          new Set(retired),
        );
        const published = await catalog.openTable(target);
        assert.equal(published.metadataLocation, outcome.metadataLocation);
        for (const [key, value] of Object.entries(moved)) {
          assert.equal(published.metadata.properties[key], value);
        }
        for (const key of retired) {
          assert.equal(published.metadata.properties[key], undefined);
        }
        assert.deepEqual(await Array.fromAsync(published.scan()), [input]);
        const [{ file }] = await published.planFiles();
        assert.equal(file.valueCounts.has(3), false);
        const footer = parquetMetadata(await localFileIO.read(file.path));
        const indexed = footer.row_groups[0].columns.flatMap(
          ({ meta_data: column }) =>
            column?.bloom_filter_offset === undefined
              ? []
              : [column.path_in_schema.join('.')],
        );
        assert.deepEqual(indexed.sort(), ['info.code', 'reading']);
        await catalog.dropTable(target);
      },
    );

    await t.test(
      'keeps ID-less Avro aliases across a REST schema rename and name reuse',
      async () => {
        const target = { namespace, name: 'legacy_name_mapping' };
        const property = 'schema.name-mapping.default';
        const optionalId = { ...schema.fields[0], required: false };
        const original = { ...schema, fields: [optionalId] };
        const mapping = JSON.stringify([{ names: ['id'], 'field-id': 1 }]);
        await catalog.createTable(target, original, {
          properties: { 'format-version': '3', [property]: mapping },
        });
        async function legacyFile(field, value) {
          const file = join(dir, 'legacy-' + field + '.avro');
          await writeFile(
            file,
            encodeAvro(
              {
                type: 'record',
                name: 'legacy',
                fields: [{ name: field, type: 'long' }],
              },
              [{ [field]: value }],
            ),
          );
          return file;
        }
        const oldFile = await legacyFile('id', 10n);
        const newFile = await legacyFile('reading', 20n);
        const empty = await catalog.openTable(target);
        await catalog.appendFiles(target, [
          await empty.describeDataFile(oldFile),
        ]);
        const reading = { ...optionalId, name: 'reading' };
        const transaction = await catalog.transaction(target, async (tx) => {
          tx.updateSchema({
            ...original,
            fields: [reading, { ...optionalId, id: 2 }],
          });
          assert.equal(
            (await catalog.openTable(target)).metadata.properties[property],
            mapping,
          );
          await tx.appendFiles([await tx.table.describeDataFile(newFile)]);
          await tx.append([{ reading: 30n, id: 40n }], { format: 'avro' });
        });
        const visible = await catalog.openTable(target);
        assert.equal(visible.metadataLocation, transaction.metadataLocation);
        assert.deepEqual(JSON.parse(visible.metadata.properties[property]), [
          { names: ['id', 'reading'], 'field-id': 1 },
          { names: [], 'field-id': 2 },
        ]);
        const rows = await Array.fromAsync(visible.scan());
        assert.deepEqual(
          rows.sort((a, b) => Number(a.reading - b.reading)),
          [
            { reading: 10n, id: null },
            { reading: 20n, id: null },
            { reading: 30n, id: 40n },
          ],
        );
        await catalog.dropTable(target);
      },
    );

    await t.test(
      'uses configured REST data paths in direct and transactional writes',
      async () => {
        const identifier = { namespace, name: 'content_locations' };
        const root = pathToFileURL(join(dir, 'content')).href;
        const contentSchema = {
          ...schema,
          fields: [
            ...schema.fields,
            { id: 2, name: 'key', type: 'string', required: true },
          ],
        };
        await catalog.createTable(identifier, contentSchema, {
          properties: {
            'format-version': '2',
            'write.data.path': root,
            'write.object-storage.enabled': 'true',
            'write.delete.mode': 'merge-on-read',
          },
          partitionSpec: {
            'spec-id': 0,
            fields: [
              {
                'source-id': 2,
                'field-id': 1000,
                name: 'key',
                transform: 'identity',
              },
            ],
          },
        });
        try {
          await catalog.append(identifier, [
            { id: 1n, key: 'same' },
            { id: 3n, key: 'same' },
          ]);
          const table = await catalog.openTable(identifier);
          const [{ file }] = await table.planFiles();
          assert.ok(file.path.startsWith(root + '/'));
          assert.match(
            file.path,
            new RegExp(
                '\\/[01]{4}\\/[01]{4}\\/[01]{4}\\/[01]{8}\\/test\\/content_lo' +
                  'cations\\/key=same\\/',
            ),
          );
          await catalog.transaction(identifier, async (tx) => {
            tx.updateProperties({
              'write.object-storage.partitioned-paths': 'false',
            });
            await tx.append([{ id: 2n, key: 'other' }], { format: 'avro' });
            await tx.deleteWhere(
              { op: 'eq', column: 'id', value: 1n },
              { format: 'avro' },
            );
          });
          const changed = await catalog.openTable(identifier);
          const tasks = await changed.planFiles();
          const appended = tasks.find(
            (task) => task.file.format === 'AVRO',
          ).file;
          const [deleted] = tasks.find(
            (task) => task.file.path === file.path,
          ).deletes;
          for (const path of [appended.path, deleted.file.path]) {
            assert.ok(path.startsWith(root + '/'));
            assert.match(
              path,
              new RegExp(
                '\\/[01]{4}\\/[01]{4}\\/[01]{4}\\/[01]{8}\\/test\\/content_' +
                  'locations\\/[\\da-f-]+(?:-pos)?\\.avro$',
              ),
            );
          }
          assert.deepEqual(
            (await Array.fromAsync(changed.scan()))
              .sort((left, right) => Number(left.id - right.id)),
            [
              { id: 2n, key: 'other' },
              { id: 3n, key: 'same' },
            ],
          );
        } finally {
          await catalog.dropTable(identifier, false);
        }
      },
    );

    await t.test(
      'honors compression settings for REST row writes and deletes',
      async () => {
        const identifier = { namespace, name: 'compression_settings' };
        await catalog.createTable(identifier, schema, {
          properties: {
            'format-version': '2',
            'write.parquet.compression-codec': 'zstd',
            'write.delete.format.default': 'avro',
            'write.delete.mode': 'merge-on-read',
            'write.delete.avro.compression-codec': 'snappy',
          },
        });
        try {
          await catalog.append(identifier, [{ id: 1n }, { id: 2n }]);
          await catalog.transaction(identifier, async (tx) => {
            tx.updateProperties({
              'write.avro.compression-codec': 'uncompressed',
            });
            await tx.append([{ id: 3n }], { format: 'avro' });
            await tx.deleteWhere({ op: 'eq', column: 'id', value: 1n });
          });
          const table = await catalog.openTable(identifier);
          const tasks = await table.planFiles();
          const parquet = tasks.find((task) => task.file.format === 'PARQUET');
          const avro = tasks.find((task) => task.file.format === 'AVRO');
          assert.equal(
            parquetMetadata(await localFileIO.read(parquet.file.path))
              .row_groups[0].columns[0].meta_data.codec,
            'ZSTD',
          );
          assert.equal(
            decodeAvro(await localFileIO.read(avro.file.path)).metadata[
              'avro.codec'
            ].toString(),
            'null',
          );
          assert.equal(
            decodeAvro(
              await localFileIO.read(parquet.deletes[0].file.path),
            ).metadata['avro.codec'].toString(),
            'snappy',
          );
          assert.deepEqual(
            (await Array.fromAsync(table.scan())).map((row) => row.id).sort(),
            [2n, 3n],
          );
        } finally {
          await catalog.dropTable(identifier);
        }
      },
    );

    await t.test(
      'deletes positions directly and within a REST transaction using the staged format',
      async () => {
        const target = { namespace, name: 'position_delete_formats' };
        await catalog.createTable(target, schema, {
          properties: {
            'format-version': '2',
            'commit.manifest-merge.enabled': 'false',
          },
        });
        try {
          const original = [1n, 2n, 3n, 4n, 5n, 6n].map((id) => ({ id }));
          await catalog.append(target, original, { maxRowsPerFile: 3 });
          const source = await catalog.openTable(target);
          const [first, second] = await source.planFiles();
          await assert.rejects(
            catalog.deletePositions(target, [
              { path: first.file.path, position: 4 },
            ]),
            /Invalid position/,
          );
          await catalog.deletePositions(target, [
            { path: first.file.path, position: 0 },
            { path: second.file.path, position: 0 },
          ]);
          await catalog.transaction(target, async (tx) => {
            tx.updateProperties({
              'write.delete.format.default': 'avro',
              'write.delete.granularity': 'file',
            });
            await tx.deletePositions([{ path: first.file.path, position: 1 }]);
            await tx.deleteEqual(['id'], [{ id: 5n }]);
            assert.deepEqual(await Array.fromAsync(tx.table.scan()), [
              { id: 3n },
              { id: 6n },
            ]);
          });
          const committed = await catalog.openTable(target);
          const tasks = await committed.planFiles();
          const files = new Map(
            tasks.flatMap((task) =>
              task.deletes.map(({ file }) => [file.path, file]),
            ),
          );
          assert.deepEqual(
            [...files.values()]
              .map((file) => [file.content, file.format])
              .sort(),
            [
              [1, 'AVRO'],
              [1, 'PARQUET'],
              [2, 'AVRO'],
            ],
          );
          const shared = [...files.values()].find(
            (file) => file.format === 'PARQUET',
          );
          assert.ok(
            tasks.every((task) =>
              task.deletes.some(({ file }) => file.path === shared.path),
            ),
          );
          assert.deepEqual(await Array.fromAsync(committed.scan()), [
            { id: 3n },
            { id: 6n },
          ]);
          const rewrite = await catalog.rewriteManifests(target);
          assert.notEqual(
            rewrite.metadata['current-snapshot-id'],
            committed.metadata['current-snapshot-id'],
          );
          for (const planning of ['client', 'server']) {
            const rows = await Array.fromAsync(
              catalog.scan(target, { planning }),
            );
            assert.deepEqual(rows.map(({ id }) => id).sort(), [3n, 6n]);
          }
          assert.deepEqual(await Array.fromAsync(source.scan()), original);
        } finally {
          await catalog.dropTable(target);
        }
      },
    );

    await t.test(
      'migrates legacy position deletes to v3 vectors through the Java REST catalog',
      async () => {
        const target = { namespace, name: 'position_delete_migration' };
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '2' },
        });
        try {
          await catalog.append(
            target,
            [1n, 2n, 3n, 4n].map((id) => ({ id })),
            { maxRowsPerFile: 2 },
          );
          const source = await catalog.openTable(target);
          const paths = (await source.planFiles()).map(({ file }) => file.path);
          await catalog.deletePositions(
            target,
            paths.map((path) => ({ path, position: 0n })),
          );
          const upgraded = await catalog.upgrade(target, 3);
          const migrated = await catalog.rewritePositionDeleteFiles(target, {
            expectedSnapshotId: upgraded.metadata['current-snapshot-id'],
          });
          assert.equal(
            migrated.metadata.snapshots.at(-1).summary.operation,
            'replace',
          );
          assert.equal(
            migrated.metadata.snapshots.at(-1).summary['added-dvs'],
            '2',
          );
          const tasks = await (await catalog.openTable(target)).planFiles();
          assert.deepEqual(
            tasks.map(({ file }) => file.path).sort(),
            paths.sort(),
          );
          assert.ok(
            tasks.every(
              (task) =>
                task.deletes.length === 1 &&
                task.deletes[0].file.format === 'PUFFIN',
            ),
          );
          const rows = await Array.fromAsync(
            catalog.scan(target, { planning: 'server' }),
          );
          assert.deepEqual(rows.map((row) => row.id).sort(), [2n, 4n]);
          assert.equal(
            (await catalog.rewritePositionDeleteFiles(target)).metadataLocation,
            migrated.metadataLocation,
          );
        } finally {
          await catalog.dropTable(target);
        }
      },
    );

    await t.test(
      'applies each staged row-operation mode in a REST transaction',
      async () => {
        const target = { namespace, name: 'row_rewrite_modes' };
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '3' },
        });
        try {
          await catalog.append(target, [{ id: 1n }, { id: 2n }, { id: 3n }]);
          let deleted;
          await catalog.transaction(target, async (tx) => {
            tx.updateProperties({ 'write.delete.mode': 'merge-on-read' });
            await tx.deleteWhere({ op: 'eq', column: 'id', value: 1n });
            deleted = tx.table.metadata['current-snapshot-id'];
            const [task] = await tx.table.planFiles();
            assert.equal(task.deletes[0].file.format, 'PUFFIN');
            tx.updateProperties({ 'write.update.mode': 'copy-on-write' });
            await tx.updateWhere(
              { op: 'eq', column: 'id', value: 2n },
              { id: 20n },
            );
            const [rewrite] = await tx.table.planFiles();
            assert.notEqual(rewrite.file.path, task.file.path);
            assert.equal(rewrite.deletes.length, 0);
          });
          const table = await catalog.openTable(target);
          const sequence = table.metadata['last-sequence-number'];
          const [updated, unchanged] = await Array.fromAsync(
            table.scan({ lineage: true }),
          );
          assert.deepEqual(updated, {
            id: 20n,
            _row_id: 1n,
            _last_updated_sequence_number: sequence,
          });
          assert.deepEqual(unchanged, {
            id: 3n,
            _row_id: 2n,
            _last_updated_sequence_number: 1n,
          });
          assert.deepEqual(
            await Array.fromAsync(table.scan({ snapshotId: deleted })),
            [{ id: 2n }, { id: 3n }],
          );
        } finally {
          await catalog.dropTable(target);
        }
      },
    );

    await t.test(
      'publishes canonical temporal defaults on create and schema updates',
      async () => {
        const identifier = { namespace, name: 'temporal_defaults' };
        const defaults = (value) => ({
          'initial-default': value,
          'write-default': value,
        });
        const created = await catalog.createTable(identifier, {
            ...schema,
            fields: [
              ...schema.fields,
              {
                id: 2,
                name: 'micro',
                type: 'timestamptz',
                required: false,
                ...defaults('1970-01-01T00:59:59.999999+01:00'),
              },
            ],
          }, {
          properties: { 'format-version': '3' },
        });
        try {
          assert.equal(
            created.metadata.schemas.at(-1).fields[1]['write-default'],
            '1969-12-31T23:59:59.999999+00:00',
          );
          await catalog.append(identifier, [{ id: 1n }]);
          const changed = await catalog.transaction(identifier, async (tx) => {
            const current = tx.table.schema;
            tx.updateSchema({
              ...current,
              fields: [
                ...current.fields,
                {
                  id: 3,
                  name: 'nano',
                  type: 'timestamptz_ns',
                  required: true,
                  ...defaults('1969-12-31T23:30:00.000000001-00:30'),
                },
              ],
            });
            await tx.append([{ id: 2n }]);
          });
          assert.equal(
            changed.metadata.schemas.at(-1).fields[2]['initial-default'],
            '1970-01-01T00:00:00.000000001+00:00',
          );
          const rows = await Array.fromAsync(
            (await catalog.openTable(identifier)).scan(),
          );
          assert.deepEqual(
            rows.sort((a, b) => Number(a.id - b.id)),
            [
              { id: 1n, micro: -1n, nano: 1n },
              { id: 2n, micro: -1n, nano: 1n },
            ],
          );
        } finally {
          await catalog.dropTable(identifier);
        }
      },
    );

    await t.test(
      'validates partition values before publishing a v3 date promotion',
      async () => {
        const input = {
          ...schema,
          fields: [
            ...schema.fields,
            { id: 2, name: 'event_date', type: 'date', required: true },
          ],
        };
        const promoted = {
          ...input,
          fields: input.fields.map((field) =>
            field.id === 2 ? { ...field, type: 'timestamp_ns' } : field,
          ),
        };
        for (const [name, transform] of [
          ['date_unpartitioned'],
          ['date_day', 'day'],
          ['date_bucket', 'bucket[16]'],
        ]) {
          const identifier = { namespace, name };
          await catalog.createTable(identifier, input, {
            properties: { 'format-version': '3' },
            ...(transform && {
              partitionSpec: {
                'spec-id': 0,
                fields: [
                  {
                    'source-id': 2,
                    'field-id': 1000,
                    name: 'date_partition',
                    transform,
                  },
                ],
              },
            }),
          });
          try {
            const before = await catalog.append(
              identifier,
              [{ id: 1n, event_date: -1 }],
              { format: 'avro' },
            );
            const change = () =>
              catalog.transaction(identifier, async (tx) => {
                tx.updateSchema(promoted);
                await tx.append([{ id: 2n, event_date: 1n }]);
              });
            if (!transform) {
              await change();
              const rows = await Array.fromAsync(
                (await catalog.openTable(identifier)).scan(),
              );
              rows.sort((a, b) => Number(a.id - b.id));
              assert.deepEqual(rows, [
                { id: 1n, event_date: -86_400_000_000_000n },
                { id: 2n, event_date: 1n },
              ]);
            } else {
              if (transform === 'day') {
                await assert.rejects(
                  change(),
                  (error) =>
                    error instanceof RestCatalogError &&
                    error.status === 400 &&
                    /Invalid source type timestamp_ns for transform: day/.test(
                      error.message,
                    ),
                );
              } else {
                await assert.rejects(
                  change(),
                  /changes partition values in spec 0/,
                );
              }
              assert.equal(
                (await catalog.loadTableMetadata(identifier)).metadataLocation,
                before.metadataLocation,
              );
            }
          } finally {
            await catalog.dropTable(identifier);
          }
        }
      },
    );

    await t.test(
      'cancels REST staging before commit and verifies a commit already in flight',
      async (subtest) => {
        const target = { namespace, name: 'write-control' };
        const base = await catalog.createTable(target, schema);
        subtest.after(() => catalog.dropTable(target));
        const path = '/tables/' + target.name;
        const staged = [];
        const controller = new AbortController();
        const reason = new Error('cancel before commit');
        await assert.rejects(
          catalog.transaction(
            target,
            async (tx) => {
              await tx.append([{ id: 1n }], { format: 'parquet' });
            },
            {
              signal: controller.signal,
              onProgress(event) {
                if (event.phase === 'file') {
                  staged.push(event.path);
                } else {
                  controller.abort(reason);
                }
              },
            },
          ),
          (error) => error === reason,
        );
        assert.ok(staged.length > 0);
        for (const file of staged) {
          await assert.rejects(access(fileURLToPath(file)), { code: 'ENOENT' });
        }
        assert.equal(
          (await catalog.loadTableMetadata(target)).metadataLocation,
          base.metadataLocation,
        );

        const inFlight = new AbortController();
        let attempted = 0;
        const observed = await connect({
          async fetch(url, request) {
            if (request.method === 'POST' && url.pathname.endsWith(path)) {
              attempted++;
              inFlight.abort(new Error('cancel during publication'));
              assert.equal(request.signal.aborted, false);
            }
            return fetch(url, request);
          },
        });
        const result = await observed.append(target, [{ id: 2n }], {
          signal: inFlight.signal,
          format: 'parquet',
        });
        assert.equal(attempted, 1);
        assert.notEqual(result.metadataLocation, base.metadataLocation);
        assert.deepEqual(await Array.fromAsync(catalog.scan(target)), [
          { id: 2n },
        ]);
      },
    );

    await t.test(
      'cleans rejected REST transactions and retains files after an ambiguous commit',
      async () => {
        const target = { namespace, name: 'transaction-recovery' };
        await catalog.createTable(target, schema, {
          properties: {
            'format-version': '3',
            'commit.status-check.min-wait-ms': '0',
          },
        });
        await catalog.append(target, [{ id: 1n }]);
        const paths = new Set();
        const fileIO = () => ({
          ...localFileIO,
          async write(path, bytes) {
            await localFileIO.write(path, bytes);
            paths.add(path);
          },
        });
        const baseline = await connect({ fileIO });
        const cancelled = new Error('cancel transaction');
        await assert.rejects(
          baseline.transaction(target, async (tx) => {
            await tx.append([{ id: 2n }]);
            throw cancelled;
          }),
          (error) => error === cancelled,
        );
        assert.ok(paths.size > 0);
        for (const path of paths) {
          await assert.rejects(localFileIO.read(path), { code: 'ENOENT' });
        }
        paths.clear();
        let calls = 0;
        let conflict = false;
        const racing = await connect({
          fileIO,
          async fetch(url, options) {
            if (
              !conflict &&
              options.method === 'POST' &&
              url.pathname.endsWith('/tables/' + target.name)
            ) {
              conflict = true;
              await catalog.append(target, [{ id: 3n }]);
            }
            return fetch(url, options);
          },
        });
        await assert.rejects(
          racing.transaction(target, async (tx) => {
            calls++;
            await tx.append([{ id: 4n }]);
          }, { retries: 0 }),
          (error) => error instanceof RestCatalogError && error.status === 409,
        );
        assert.equal(calls, 1);
        assert.ok(paths.size > 0);
        for (const path of paths) {
          await assert.rejects(localFileIO.read(path), { code: 'ENOENT' });
        }
        paths.clear();

        let lost = false;
        let preventReconciliation = false;
        let stale;
        let checks = 0;
        const network = await connect({
          fileIO,
          async fetch(url, options) {
            if (
              lost &&
              options.method === 'GET' &&
              url.pathname.endsWith('/tables/' + target.name)
            ) {
              checks++;
              if (preventReconciliation) {
                throw new Error('Reload unavailable');
              }
              if (checks === 1) {
                return new Response(stale, {
                  headers: { 'content-type': 'application/json' },
                });
              }
            }
            const reply = await fetch(url, options);
            if (
              !lost &&
              reply.ok &&
              options.method === 'POST' &&
              url.pathname.endsWith('/tables/' + target.name)
            ) {
              lost = true;
              if (!preventReconciliation) {
                await catalog.append(target, [{ id: 7n }]);
              }
              return new Response(null, { status: 507 });
            }
            if (
              !lost &&
              reply.ok &&
              options.method === 'GET' &&
              url.pathname.endsWith('/tables/' + target.name)
            ) {
              stale = await reply.clone().text();
            }
            return reply;
          },
        });
        await network.transaction(target, async (tx) => {
          await tx.append([{ id: 5n }]);
        });
        assert.ok(lost);
        assert.equal(checks, 2);
        for (const path of paths) {
          assert.ok((await localFileIO.read(path)).length);
        }
        paths.clear();
        lost = false;
        preventReconciliation = true;
        await assert.rejects(
          network.transaction(target, async (tx) => {
            await tx.append([{ id: 6n }]);
          }),
          RestCommitUnknownError,
        );
        assert.ok(paths.size > 0);
        for (const path of paths) {
          assert.ok((await localFileIO.read(path)).length);
        }
        const visible = await catalog.openTable(target);
        assert.deepEqual(
          (await Array.fromAsync(visible.scan())).map((row) => row.id).sort(),
          [1n, 3n, 5n, 6n, 7n],
        );
        await catalog.dropTable(target);
      },
    );

    await t.test(
      'retains staged schema IDs and encryption keys across a REST transaction',
      async () => {
        const target = { namespace, name: 'transaction-encrypted' };
        await catalog.createTable(target, schema, {
          properties: {
            'format-version': '3',
            'encryption.key-id': fixtureMasterKeyId,
          },
        });
        let staged;
        const result = await catalog.transaction(target, async (tx) => {
          tx.updateSchema({
            ...schema,
            fields: [{ ...schema.fields[0], name: 'label' }],
          });
          await tx.append([{ label: 1n }, { label: 2n }, { label: 3n }], {
            format: 'avro',
            encryption,
          });
          staged = tx.table.metadata['current-snapshot-id'];
          tx.updateSchema(schema);
          await tx.updateWhere(
            { op: 'eq', column: 'id', value: 2n },
            { id: 20n },
            { encryption },
          );
          await tx.deleteEqual(['id'], [{ id: 3n }], { encryption });
          await tx.compact({
            selection: { rewriteAll: true },
            encryption,
            format: 'parquet',
          });
          await tx.rewriteManifests({ encryption });
        });
        assert.equal(result.metadata['current-schema-id'], 0);
        assert.equal(result.metadata.snapshots.length, 5);
        assert.ok(
          result.metadata.snapshots.every((snapshot) => snapshot['key-id']),
        );
        assert.deepEqual(
          result.metadata['snapshot-log'].map((log) => log['snapshot-id']),
          [result.metadata['current-snapshot-id']],
        );
        const table = await catalog.openTable(target);
        assert.deepEqual(
          (await Array.fromAsync(table.scan({ encryption })))
            .map((row) => row.id)
            .sort(),
          [1n, 20n],
        );
        assert.deepEqual(
          (
            await Array.fromAsync(
              table.scan({ snapshotId: staged, encryption }),
            )
          )
            .map((row) => row.label)
            .sort(),
          [1n, 2n, 3n],
        );
        await catalog.dropTable(target);
      },
    );
    await t.test(
      'registers existing files directly and through a REST transaction',
      async () => {
        const target = { namespace, name: 'external-files' };
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '3' },
        });
        const opened = await catalog.openTable(target);
        const files = [];
        for (const value of [1n, 2n]) {
          const path = join(dir, `external-${value}.avro`);
          await writeFile(path, encodeRows(schema, [{ id: value }]));
          files.push(await opened.describeDataFile(path));
        }
        const protectedPaths = new Set(files.map((file) => file.path));
        const readDataFiles = new Set();
        const importer = await connect({
          fileIO: () => ({
            ...localFileIO,
            read(path) {
              if (protectedPaths.has(path)) {
                readDataFiles.add(path);
              }
              return localFileIO.read(path);
            },
            readRange(path, offset, length) {
              if (protectedPaths.has(path)) {
                readDataFiles.add(path);
              }
              return localFileIO.readRange(path, offset, length);
            },
            write(path, bytes) {
              assert.equal(protectedPaths.has(path), false);
              return localFileIO.write(path, bytes);
            },
            delete(path) {
              assert.equal(protectedPaths.has(path), false);
              return localFileIO.delete(path);
            },
          }),
        });
        await importer.appendFiles(target, [files[0]]);
        const cancel = new Error('abort external file addition');
        await assert.rejects(
          importer.transaction(target, async (tx) => {
            await tx.appendFiles([files[1]]);
            throw cancel;
          }),
          (error) => error === cancel,
        );
        assert.deepEqual(
          await Array.fromAsync((await catalog.openTable(target)).scan()),
          [{ id: 1n }],
        );
        await importer.transaction(target, async (tx) => {
          await tx.appendFiles([files[1]]);
          tx.updateProperties({ imported: 'yes' });
        });
        await assert.rejects(
          importer.appendFiles(target, [files[1]]),
          /already live/,
        );
        assert.deepEqual(readDataFiles, protectedPaths);
        const result = await catalog.openTable(target);
        assert.equal(result.metadata.properties.imported, 'yes');
        assert.deepEqual(
          (await Array.fromAsync(result.scan())).map((row) => row.id).sort(),
          [1n, 2n],
        );
        for (const file of files) {
          assert.equal(await localFileIO.size(file.path), file.fileSize);
        }
        await catalog.dropTable(target);
      },
    );
    await t.test('validates v3 file rewrites before a Java REST commit',
      async (subtest) => {
        const target = { namespace, name: 'external-rewrite' };
        await catalog.createTable(target, schema, { formatVersion: 3 });
        subtest.after(() => catalog.dropTable(target));
        await catalog.append(target, [
          { id: 1n }, { id: 2n }, { id: 3n },
        ]);
        const initial = await catalog.openTable(target);
        const [source] = await initial.planFiles();
        await catalog.deletePositions(target, [
          { path: source.file.path, position: 0n },
        ]);
        const base = await catalog.openTable(target);
        const head = base.metadata['current-snapshot-id'];
        const expected = await Array.fromAsync(base.scan({ lineage: true }));
        async function write(name, rows) {
          const path = join(dir, `${name}.avro`);
          const bytes = encodeRows({
            ...schema, fields: [...schema.fields, ...lineageFields([])],
          }, rows);
          await writeFile(path, bytes);
          return { path, format: 'AVRO', fileSize: bytes.length,
            recordCount: rows.length };
        }
        const delta = (file) => ({
          addDataFiles: [file], removeDataFiles: [source.file.path],
        });
        const settings = { validateFromSnapshot: head };
        const incomplete = await write('incomplete-rewrite', expected.slice(1));
        await assert.rejects(
          catalog.rewriteFiles(target, delta(incomplete), settings),
          /must preserve every visible row/,
        );
        const unchanged = await catalog.openTable(target);
        assert.equal(unchanged.metadata['current-snapshot-id'], head);

        const replacement = await write('complete-rewrite', expected);
        await catalog.transaction(target, async (tx) => {
          await tx.rewriteFiles(delta(replacement), settings);
        });
        assert.deepEqual(await Array.fromAsync(catalog.scan(target, {
          lineage: true, planning: 'server',
        })), expected);
      },
    );
    await t.test(
      'publishes a file overwrite by filter in one Java REST snapshot',
      async () => {
        const target = { namespace, name: 'file-overwrite' };
        await catalog.createTable(target, schema, {
          properties: { 'format-version': '3' },
        });
        await catalog.append(target, [{ id: 1n }, { id: 2n }]);
        const [original] = await (await catalog.openTable(target)).planFiles();
        await catalog.append(target, [{ id: 20n }]);
        const base = await catalog.deletePositions(target, [
          { path: original.file.path, position: 0n },
        ]);
        const path = join(dir, 'overwrite-input.avro');
        await writeFile(path, encodeRows(schema, [{ id: 2n }]));
        const addition = await (
          await catalog.openTable(target)
        ).describeDataFile(path);
        const committed = await catalog.overwriteFiles(
          target,
          { op: 'lte', column: 'id', value: 2n },
          [addition],
          {
            expectedSnapshotId: base.metadata['current-snapshot-id'],
          },
        );
        const head = selectSnapshot(committed.metadata);
        assert.equal(
          committed.metadata.snapshots.length,
          base.metadata.snapshots.length + 1,
        );
        assert.equal(
          head['parent-snapshot-id'],
          base.metadata['current-snapshot-id'],
        );
        assert.equal(head.summary.operation, 'overwrite');
        assert.equal(head.summary['removed-dvs'], '1');
        const rows = await Array.fromAsync(
          (await catalog.openTable(target)).scan(),
        );
        assert.deepEqual(
          rows.map((row) => row.id).sort((a, b) => Number(a - b)),
          [2n, 20n],
        );
        assert.equal(await localFileIO.size(addition.path), addition.fileSize);
        await catalog.dropTable(target);
      },
    );
    await catalog.dropNamespace(namespace);
    assert.equal(await catalog.namespaceExists(namespace), false);
    assert.deepEqual(await catalog.listNamespaces(), []);
  },
);
