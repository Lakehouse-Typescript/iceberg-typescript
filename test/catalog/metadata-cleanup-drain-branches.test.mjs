import assert from 'node:assert/strict';
import { test } from 'node:test';
import { drainMetadataCleanup } from
  '../../dist/catalog/sql/maintenance/cleanup.js';
import { cleanupFileKey } from '../../dist/io/files/identity.js';
import {
  buildInitialMetadata,
  stringifyIcebergJson,
} from '../../dist/metadata/index.js';

const tableLocation = 's3://bucket/ns/table';
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const uuid = '00000000-0000-4000-8000-000000000001';

function metadata(
  version = 2,
  { tableUuid = uuid, location = tableLocation } = {},
) {
  const value = buildInitialMetadata(location, schema, {
    formatVersion: version,
    now: 1,
  }).metadata;
  if (tableUuid === null) {
    delete value['table-uuid'];
  } else {
    value['table-uuid'] = tableUuid;
  }
  return Buffer.from(stringifyIcebergJson(value));
}

function job(path, options = {}) {
  return {
    key: cleanupFileKey(path),
    path,
    uuid,
    tableLocation,
    ...options,
  };
}

function queue({ jobs = [], pointers = [], claim = true } = {}) {
  const calls = { limits: [], claims: [], completed: [], deferred: [] };
  return {
    calls,
    jobs: async (limit) => {
      calls.limits.push(limit);
      return jobs;
    },
    pointers: async () => pointers,
    claim: async (...args) => {
      calls.claims.push(args);
      return claim;
    },
    complete: async (key) => calls.completed.push(key),
    defer: async (key) => calls.deferred.push(key),
  };
}

function storage({ files = [], contents = new Map(), deleted = true,
  deleteError, readError } = {}) {
  const calls = { listings: [], reads: [], deletions: [] };
  return {
    calls,
    read: async (path) => {
      calls.reads.push(path);
      if (readError) {
        throw readError;
      }
      const value = contents.get(path);
      if (!value) {
        throw Object.assign(new Error('Missing metadata'), { code: 'ENOENT' });
      }
      return value;
    },
    async *listFiles(directory, signal) {
      calls.listings.push({ directory, signal });
      yield* files;
    },
    async deleteFileIfUnchanged(file, signal) {
      calls.deletions.push({ file, signal });
      if (deleteError) {
        throw deleteError;
      }
      return deleted;
    },
  };
}

test('metadata cleanup validates options and stops on an aborted signal', async () => {
  const queueState = queue();
  const io = storage();
  await assert.rejects(
    drainMetadataCleanup(queueState, io, { limit: 0 }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    drainMetadataCleanup(queueState, { read: async () => Buffer.alloc(0) }, {}),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );
  await assert.rejects(
    drainMetadataCleanup(queueState, io, { signal: AbortSignal.abort() }),
    { name: 'AbortError' },
  );
  assert.deepEqual(queueState.calls.limits, []);
});

test('metadata cleanup defers retained and unlisted files from one pointer snapshot', async () => {
  const retainedPath = tableLocation + '/v1.metadata.json';
  const unlistedPath = tableLocation + '/v2.metadata.json';
  const queueState = queue({
    jobs: [job(retainedPath), job(unlistedPath)],
    pointers: [{
      location: tableLocation + '/current.metadata.json',
      previous: retainedPath,
      table: false,
    }],
  });
  const io = storage();

  assert.deepEqual(
    await drainMetadataCleanup(queueState, io, { limit: 7 }),
    { deleted: 0, skipped: 0, deferred: 2, failures: [] },
  );
  assert.deepEqual(queueState.calls.deferred, [
    cleanupFileKey(retainedPath), cleanupFileKey(unlistedPath),
  ]);
  assert.equal(io.calls.listings.length, 1);
  assert.equal(queueState.calls.claims.length, 0);
});

test('metadata cleanup filters stale listings and deletes a matching table file', async () => {
  const path = tableLocation + '/v1.metadata.json';
  const currentPath = tableLocation + '/current.metadata.json';
  const queueState = queue({
    jobs: [job(path)],
    pointers: [{
      location: currentPath,
      previous: null,
      table: true,
    }],
  });
  const io = storage({
    files: [
      { path: 's3://bucket/elsewhere/file', version: '1', lastModifiedMs: 1 },
      { path, version: undefined, lastModifiedMs: 1 },
      { path, version: '*', lastModifiedMs: 1 },
      { path, version: 'bad-time', lastModifiedMs: Number.NaN },
      {
        path: path.replace('s3://', 's3a://'),
        version: 'current',
        lastModifiedMs: 2,
      },
    ],
    contents: new Map([
      [path, metadata()],
      [currentPath, metadata()],
    ]),
  });
  const signal = new AbortController().signal;

  assert.deepEqual(
    await drainMetadataCleanup(queueState, io, { signal }),
    { deleted: 1, skipped: 0, deferred: 0, failures: [] },
  );
  assert.deepEqual(io.calls.listings.map(({ directory }) => directory), [
    tableLocation,
  ]);
  assert.equal(io.calls.listings[0].signal, signal);
  assert.deepEqual(io.calls.reads, [currentPath, path]);
  assert.equal(io.calls.deletions[0].file.path, path);
  assert.deepEqual(queueState.calls.completed, [cleanupFileKey(path)]);
  assert.equal(queueState.calls.claims[0][1].version, 'current');
});

test('metadata cleanup rejects another table and defers an unclaimed candidate', async () => {
  const path = tableLocation + '/v1.metadata.json';
  const file = { path, version: 'v1', lastModifiedMs: 1 };
  const mismatchQueue = queue({ jobs: [job(path)] });
  const mismatchIO = storage({
    files: [file],
    contents: new Map([[path, metadata(2, {
      tableUuid: '00000000-0000-4000-8000-000000000002',
    })]]),
  });
  assert.deepEqual(
    await drainMetadataCleanup(mismatchQueue, mismatchIO, {}),
    { deleted: 0, skipped: 0, deferred: 1, failures: [] },
  );
  assert.equal(mismatchQueue.calls.claims.length, 0);

  const unclaimedQueue = queue({ jobs: [job(path)], claim: false });
  const unclaimedIO = storage({
    files: [file],
    contents: new Map([[path, metadata()]]),
  });
  assert.deepEqual(
    await drainMetadataCleanup(unclaimedQueue, unclaimedIO, {}),
    { deleted: 0, skipped: 0, deferred: 1, failures: [] },
  );
  assert.equal(unclaimedQueue.calls.claims.length, 1);
  assert.equal(unclaimedIO.calls.deletions.length, 0);
});

test('metadata cleanup supports v1 location checks and skips unchanged deletions', async () => {
  const path = tableLocation + '/v1.metadata.json';
  const v1Job = job(path, { uuid: null });
  const queueState = queue({ jobs: [v1Job, { ...v1Job, key: 'skip-key' }] });
  const io = storage({
    files: [{ path, version: 'v1', lastModifiedMs: 1 }],
    contents: new Map([[path, metadata(1, { tableUuid: null })]]),
    deleted: false,
  });

  const result = await drainMetadataCleanup(
    queueState, io, { signal: new AbortController().signal },
  );
  assert.deepEqual(
    result,
    { deleted: 0, skipped: 1, deferred: 1, failures: [] },
  );
  assert.equal(io.calls.deletions.length, 1);
  assert.deepEqual(queueState.calls.completed, [cleanupFileKey(path)]);
  assert.deepEqual(queueState.calls.deferred, ['skip-key']);
});

test('metadata cleanup defers storage errors and retries failed delete jobs', async () => {
  const path = tableLocation + '/v1.metadata.json';
  const ioError = new Error('metadata read failed');
  const readQueue = queue({ jobs: [job(path)] });
  const readIO = storage({
    files: [{ path, version: 'v1', lastModifiedMs: 1 }],
    readError: ioError,
  });
  const readResult = await drainMetadataCleanup(readQueue, readIO, {
    signal: new AbortController().signal,
  });
  assert.equal(readResult.failures[0].error, ioError);
  assert.deepEqual(readQueue.calls.deferred, [cleanupFileKey(path)]);

  const deleteError = new Error('conditional delete failed');
  const directQueue = queue({
    jobs: [{
      ...job(path),
      file: { path, version: 'v1', lastModifiedMs: 1 },
    }],
  });
  const directIO = storage({ deleteError });
  const directResult = await drainMetadataCleanup(directQueue, directIO, {});
  assert.equal(directResult.failures[0].error, deleteError);
  assert.deepEqual(directQueue.calls.deferred, [cleanupFileKey(path)]);
  assert.deepEqual(directQueue.calls.completed, []);
});
