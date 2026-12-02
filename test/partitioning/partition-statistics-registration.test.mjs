import assert from 'node:assert/strict';
import { access, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { CommitConflictError } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import {
  parseIcebergJson,
  RestCatalog,
  stringifyIcebergJson,
} from '../../dist/index.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import { createTable, snapshotId } from './partition-statistics-fixture.mjs';

const blob = (data) => ({
  type: 'example-stats-v1',
  fields: [1],
  data: Buffer.from(data),
});

test(
  'retrying statistics registration keeps the selected snapshot and concurrent descriptors and keys',
  async (t) => {
    const encryption = fixtureEncryption;
    const initial = await createTable(t, {
      formatVersion: 3,
      properties: { 'encryption.key-id': fixtureMasterKeyId },
    });
    const first = await initial.append([{ id: 1n, region: 'north' }], {
      encryption,
    });
    const firstSnapshot = snapshotId(first);
    const second = await first.append([{ id: 2n, region: 'south' }], {
      encryption,
    });
    const secondSnapshot = snapshotId(second);
    const withFirstStats = await second.writeTableStatistics(
      [blob('other snapshot')],
      { encrypt: true, encryption },
    );
    const withPartition = await first.writePartitionStatistics({
      encryption,
      format: 'avro',
    });
    assert.equal(snapshotId(withPartition), secondSnapshot);
    assert.equal(
      withPartition.metadata['partition-statistics'][0]['snapshot-id'],
      firstSnapshot,
    );
    const withHistorical = await first.writeTableStatistics(
      [blob('historical')],
      { encrypt: true, encryption },
    );
    assert.equal(snapshotId(withHistorical), secondSnapshot);
    assert.equal(withHistorical.metadata.statistics.length, 2);
    const knownKeys = new Set(
      withHistorical.metadata['encryption-keys'].map((key) => key['key-id']),
    );
    assert.ok(
      withFirstStats.metadata['encryption-keys'].every((key) =>
        knownKeys.has(key['key-id']),
      ),
    );
    const replacement = await first.writeTableStatistics(
      [blob('replacement')],
      {
        encrypt: true,
        encryption,
      },
    );
    assert.equal(
      replacement.metadata.statistics.filter(
        (file) => file['snapshot-id'] === firstSnapshot,
      ).length,
      1,
    );
    const firstStats = await replacement.readTableStatistics({
      snapshotId: firstSnapshot,
      encryption,
    });
    const secondStats = await replacement.readTableStatistics({
      snapshotId: secondSnapshot,
      encryption,
    });
    assert.equal((await firstStats.readBlob(0)).toString(), 'replacement');
    assert.equal((await secondStats.readBlob(0)).toString(), 'other snapshot');
    assert.deepEqual(
      (
        await replacement.readPartitionStatistics({ snapshotId: firstSnapshot })
      ).map((row) => row.partition),
      [{ region: 'north' }],
    );
  },
);

test(
  'statistics registration cleans its staged file on exhausted retries or expired input',
  async (t) => {
    const initial = await createTable(t);
    const first = await initial.append([{ id: 1n, region: 'north' }]);
    const second = await first.append([{ id: 2n, region: 'south' }]);
    const files = async () =>
      (await readdir(join(second.directory, 'metadata'))).filter((name) =>
        /^(partition-)?stats-/.test(name),
      );
    await assert.rejects(
      first.writeTableStatistics([blob('conflict')], { retries: 0 }),
      CommitConflictError,
    );
    assert.deepEqual(await files(), []);
    await second.expireSnapshots({
      olderThan: Date.now() + 60_000,
      retainLast: 1,
    });
    await assert.rejects(first.writePartitionStatistics(), /Unknown snapshot/);
    assert.deepEqual(await files(), []);
  },
);

test(
  'registers and removes an existing local partition statistics file by retained snapshot',
  async (t) => {
    const initial = await createTable(t, { formatVersion: 4 });
    const first = await initial.append([{ id: 1n, region: 'north' }]);
    const target = snapshotId(first);
    const written = await first.writePartitionStatistics({ format: 'avro' });
    const [descriptor] = written.metadata['partition-statistics'];
    const path = descriptor['statistics-path'];
    const unregistered = await written.removePartitionStatistics(target);
    assert.deepEqual(await unregistered.readPartitionStatistics(), []);
    assert.equal(
      await unregistered.removePartitionStatistics(target),
      unregistered,
    );
    await access(new URL(path));

    const latest = await unregistered.append([{ id: 2n, region: 'south' }]);
    const input = {
      ...descriptor,
      'statistics-path': path.slice(initial.metadata.location.length + 1),
      'file-size-in-bytes': Number(descriptor['file-size-in-bytes']),
    };
    await assert.rejects(
      unregistered.registerPartitionStatistics(input, { retries: 0 }),
      CommitConflictError,
    );
    await access(new URL(path));
    const registered = await unregistered.registerPartitionStatistics(input);
    assert.equal(snapshotId(registered), snapshotId(latest));
    assert.deepEqual(registered.metadata['partition-statistics'], [descriptor]);
    assert.deepEqual(
      (await registered.readPartitionStatistics({ snapshotId: target })).map(
        (row) => row.partition,
      ),
      [{ region: 'north' }],
    );
    await assert.rejects(
      registered.registerPartitionStatistics({ ...input, 'snapshot-id': 0n }),
      /Unknown snapshot/,
    );
    await assert.rejects(
      registered.registerPartitionStatistics({
        ...input,
        'file-size-in-bytes': -1n,
      }),
      /Invalid partition statistics file/,
    );
  },
);

test(
  'REST retries a proven statistics conflict using one staged path for the original snapshot',
  async (t) => {
    const initial = await createTable(t);
    const first = await initial.append([{ id: 1n, region: 'north' }]);
    const latest = await first.append([{ id: 2n, region: 'south' }]);
    const tablePath = '/v1/namespaces/db/tables/stats';
    const identifier = { namespace: ['db'], name: 'stats' };
    const requests = [];
    const written = [];
    const respond = (table, metadata = table.metadata) =>
      new Response(
        stringifyIcebergJson({
          metadata,
          'metadata-location': table.metadataLocation,
          config: { token: table === first ? 'first' : 'latest' },
        }),
      );
    const rest = await RestCatalog.connect('https://catalog.invalid', {
      fileIO: () => ({
        ...localFileIO,
        async write(path, bytes, signal) {
          written.push(path);
          await localFileIO.write(path, bytes, signal);
        },
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return Response.json({});
        }
        assert.equal(url.pathname, tablePath);
        if (request.method === 'GET') {
          return respond(requests.length ? latest : first);
        }
        const change = parseIcebergJson(request.body);
        requests.push(change);
        if (requests.length === 1) {
          assert.equal(request.headers.get('Authorization'), 'Bearer first');
          assert.equal(
            change.requirements.at(-1)['snapshot-id'],
            snapshotId(first),
          );
          return Response.json(
            {
              error: {
                type: 'CommitFailedException',
                message: 'snapshot changed',
              },
            },
            { status: 409 },
          );
        }
        assert.equal(request.headers.get('Authorization'), 'Bearer latest');
        assert.deepEqual(
          change.requirements.map((requirement) => requirement.type),
          ['assert-table-uuid'],
        );
        const file = change.updates.at(-1).statistics;
        assert.deepEqual(file, requests[0].updates.at(-1).statistics);
        return respond(latest, { ...latest.metadata, statistics: [file] });
      },
    });
    const committed = await rest.writeTableStatistics(identifier, [
      blob('retained first snapshot'),
    ]);
    assert.equal(
      committed.metadata.statistics[0]['snapshot-id'],
      snapshotId(first),
    );
    assert.deepEqual(written, [
      committed.metadata.statistics[0]['statistics-path'],
    ]);
    assert.equal(requests.length, 2);
  },
);

test(
  'REST registers and removes existing partition statistics without writing storage',
  async (t) => {
    const first = await (
      await createTable(t)
    ).append([{ id: 1n, region: 'north' }]);
    const written = await first.writePartitionStatistics({ format: 'avro' });
    const [descriptor] = written.metadata['partition-statistics'];
    const target = snapshotId(first);
    const latest = await (
      await written.removePartitionStatistics(target)
    ).append([{ id: 2n, region: 'south' }]);
    const identifier = { namespace: ['db'], name: 'stats' };
    let active = first.metadata;
    const requests = [];
    const respond = () =>
      new Response(
        stringifyIcebergJson({
          metadata: active,
          'metadata-location': latest.metadataLocation,
        }),
      );
    const rest = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () =>
        assert.fail('Registering external statistics must not open file I/O'),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return Response.json({});
        }
        if (request.method === 'GET') {
          return respond();
        }
        const { requirements, updates } = parseIcebergJson(request.body);
        requests.push(updates);
        if (requests.length === 1) {
          assert.deepEqual(
            requirements[1],
            parseIcebergJson(
              stringifyIcebergJson({
                type: 'assert-ref-snapshot-id',
                ref: 'main',
                'snapshot-id': target,
              }),
            ),
          );
          active = latest.metadata;
          return Response.json(
            {
              error: {
                type: 'CommitFailedException',
                message: 'snapshot changed',
              },
            },
            { status: 409 },
          );
        }
        assert.equal(requirements.length, 1);
        if (requests.length === 2) {
          assert.deepEqual(updates, requests[0]);
          assert.deepEqual(
            updates,
            parseIcebergJson(
              stringifyIcebergJson([
                {
                  action: 'set-partition-statistics',
                  'partition-statistics': descriptor,
                },
              ]),
            ),
          );
          active = { ...active, 'partition-statistics': [descriptor] };
        } else {
          assert.deepEqual(
            updates,
            parseIcebergJson(
              stringifyIcebergJson([
                {
                  action: 'remove-partition-statistics',
                  'snapshot-id': target,
                },
              ]),
            ),
          );
          active = { ...active, 'partition-statistics': [] };
        }
        return respond();
      },
    });
    const registered = await rest.registerPartitionStatistics(
      identifier,
      descriptor,
    );
    assert.deepEqual(registered.metadata['partition-statistics'], [descriptor]);
    const removed = await rest.removePartitionStatistics(identifier, target);
    assert.deepEqual(removed.metadata['partition-statistics'], []);
    await rest.removePartitionStatistics(identifier, target);
    assert.equal(requests.length, 3);
    await access(new URL(descriptor['statistics-path']));
  },
);

test('REST writes and scans partition statistics through catalog routes',
  async (t) => {
    const table = await createTable(t);
    const populated = await table.append([
      { id: 1n, region: 'north' },
      { id: 2n, region: 'south' },
    ]);
    let metadata = populated.metadata;
    const identifier = { namespace: ['db'], name: 'stats' };
    const response = () => new Response(stringifyIcebergJson({
      metadata,
      'metadata-location': populated.metadataLocation,
    }));
    const rest = await RestCatalog.connect('http://catalog.invalid', {
      allowLocalFileIO: true,
      fileIO: () => localFileIO,
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return Response.json({});
        }
        if (request.method === 'POST') {
          const { updates } = parseIcebergJson(request.body);
          const partitionUpdate = updates.find(
            (item) => item.action === 'set-partition-statistics',
          );
          const tableUpdate = updates.find(
            (item) => item.action === 'set-statistics',
          );
          if (partitionUpdate) {
            metadata = {
              ...metadata,
              'partition-statistics': [
                partitionUpdate['partition-statistics'],
              ],
            };
          } else {
            assert.ok(tableUpdate);
            metadata = {
              ...metadata,
              statistics: [tableUpdate.statistics],
            };
          }
        }
        return response();
      },
    });

    const written = await rest.writePartitionStatistics(identifier, {
      format: 'avro',
    });
    assert.equal(written.metadata['partition-statistics'].length, 1);
    assert.equal(
      written.metadata['partition-statistics'][0]['snapshot-id'],
      snapshotId(populated),
    );
    const distinct = await rest.writeDistinctValueStatistics(identifier, [1]);
    assert.equal(distinct.metadata.statistics.length, 1);
    const rows = await Array.fromAsync(
      rest.scanPartitionStatistics(identifier),
    );
    assert.equal(rows.length, 2);
  },
);
