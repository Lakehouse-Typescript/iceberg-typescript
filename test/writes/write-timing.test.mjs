import assert from 'node:assert/strict';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { parseIcebergJson, RestCatalog } from '../../dist/index.js';
import { measureWriteTiming } from '../../dist/write/timing.js';
import { directory, json, rows, schema } from './write-control-fixture.mjs';

function checkTimings(events, stages) {
  assert.deepEqual(new Set(events.map(({ stage }) => stage)), new Set(stages));
  for (const event of events) {
    assert.equal(event.outcome, 'success');
    assert.ok(Number.isFinite(event.durationMs) && event.durationMs >= 0);
  }
}

const stages = ['data-files', 'manifest-prepare', 'manifest-write', 'commit'];

test('local writes report timings without changing publication', async (t) => {
  const table = await LocalTable.create(await directory(t), schema);
  const events = [];
  const committed = await table.append(rows, {
    format: 'avro',
    onTiming(event) {
      events.push(event);
      if (event.stage === 'manifest-prepare') {
        throw new Error('observer failed');
      }
      if (event.stage === 'commit') {
        return Promise.reject(new Error('observer failed'));
      }
    },
  });
  checkTimings(events, stages);
  assert.equal(await committed.countRows(), 2n);
});

test('failed data writes report the failure and preserve the error', async (t) => {
  const table = await LocalTable.create(await directory(t), schema);
  const events = [];
  const error = new Error('input failed');
  async function* input() {
    yield rows[0];
    throw error;
  }
  await assert.rejects(table.append(input(), {
    onTiming: (event) => { events.push(event); },
  }), (actual) => actual === error);
  assert.deepEqual(events.map(({ stage, outcome }) => [stage, outcome]), [
    ['data-files', 'failure'],
  ]);
});

test('REST writes report the catalog request separately', async (t) => {
  const table = await LocalTable.create(
    await directory(t), schema, { formatVersion: 2 },
  );
  const metadata = structuredClone(table.metadata);
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return json({});
      }
      if (request.method === 'POST') {
        const { updates } = parseIcebergJson(request.body);
        const { snapshot } = updates.find((update) =>
          update.action === 'add-snapshot',
        );
        metadata.snapshots.push(snapshot);
        metadata['last-sequence-number'] = snapshot['sequence-number'];
        metadata['current-snapshot-id'] = snapshot['snapshot-id'];
        metadata.refs = {
          main: { type: 'branch', 'snapshot-id': snapshot['snapshot-id'] },
        };
      }
      return json({
        metadata, 'metadata-location': table.metadataLocation,
      });
    },
  });
  const events = [];
  await catalog.append({ namespace: ['test'], name: 'timings' }, rows, {
    format: 'avro',
    onTiming: (event) => { events.push(event); },
  });
  checkTimings(events, stages);
  assert.equal(events.length, stages.length);
});

test('a rejected catalog request reports the failed commit', async (t) => {
  const table = await LocalTable.create(await directory(t), schema);
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    async fetch(url, request) {
      if (url.pathname === '/v1/config') {
        return json({});
      }
      if (request.method === 'POST') {
        return new Response(JSON.stringify({
          error: { type: 'BadRequestException', message: 'rejected' },
        }), { status: 400 });
      }
      return json({
        metadata: table.metadata, 'metadata-location': table.metadataLocation,
      });
    },
  });
  const events = [];
  const identifier = { namespace: ['test'], name: 'timings' };
  await assert.rejects(catalog.append(identifier, rows, {
    format: 'avro',
    retries: 0,
    onTiming: (event) => { events.push(event); },
  }), /rejected/u);
  assert.deepEqual(events.at(-1).stage, 'commit');
  assert.deepEqual(events.at(-1).outcome, 'failure');
});

test('pipelined writes report completion without blocking the next stage', async () => {
  const final = Promise.withResolvers();
  const events = [];
  const value = { pending: final.promise };
  assert.equal(await measureWriteTiming(
    (event) => { events.push(event); }, 'data-files',
    async () => value, (result) => result.pending,
  ), value);
  assert.deepEqual(events, []);
  final.reject(new Error('late write failed'));
  await Promise.resolve();
  assert.deepEqual(events.map(({ stage, outcome }) => [stage, outcome]), [
    ['data-files', 'failure'],
  ]);
});
