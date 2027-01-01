import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  createMetadata,
  RestCatalog,
  RestCatalogError,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  checkCommitStatus,
  commitStatusPolicy,
} from '../../dist/commit/status.js';
import { jitteredCommitBackoff } from '../../dist/runtime/retry-timing.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const evolvedSchema = {
  ...schema,
  'schema-id': 1,
  fields: [
    ...schema.fields,
    { id: 2, name: 'label', type: 'string', required: false },
  ],
};
const retryProperties = {
  'commit.retry.num-retries': '3',
  'commit.retry.min-wait-ms': '80',
  'commit.retry.max-wait-ms': '120',
};

test('commit retry jitter spreads retries without violating min-wait', () => {
  const originalRandom = Math.random;
  try {
    Math.random = () => 0;
    assert.equal(jitteredCommitBackoff(0, 100, 1_000), 100);
    assert.equal(jitteredCommitBackoff(1, 100, 1_000), 200);
    assert.equal(jitteredCommitBackoff(4, 100, 1_000), 500);

    Math.random = () => 0.999999999;
    assert.equal(jitteredCommitBackoff(0, 100, 1_000), 200);
    assert.equal(jitteredCommitBackoff(1, 100, 1_000), 400);
    assert.equal(jitteredCommitBackoff(4, 100, 1_000), 1_000);
  } finally {
    Math.random = originalRandom;
  }
});

test(
  'commit status checks distinguish an absent receipt from a receipt read failure and can recover from both',
  async () => {
    const properties = {
      'commit.status-check.num-retries': '2',
      'commit.status-check.min-wait-ms': '0',
    };
    let reads = 0;
    const recovered = await checkCommitStatus(
      commitStatusPolicy({ properties }),
      async () => {
        if (++reads === 1) {
          return;
        }
        if (reads === 2) {
          throw new Error('temporary catalog read failure');
        }
        return 'receipt';
      },
    );
    assert.deepEqual(recovered, { value: 'receipt' });
    assert.equal(reads, 3);

    reads = 0;
    const single = await checkCommitStatus(
      commitStatusPolicy({
        properties: { ...properties, 'commit.status-check.num-retries': '0' },
      }),
      async () => {
        reads++;
      },
    );
    assert.equal('value' in single, false);
    assert.equal(reads, 1);
  },
);

test(
  'the status deadline bounds an unanswered read',
  { timeout: 5000 },
  async () => {
    const policy = commitStatusPolicy({
      properties: { 'commit.status-check.total-timeout-ms': '15' },
    });
    let request;
    const outcome = await checkCommitStatus(policy, (signal) => {
      request = signal;
      return Promise.withResolvers().promise;
    });
    assert.equal(request.aborted, true);
    assert.match(outcome.cause.message, /Commit status check timed out/);
  },
);

test('one verification signal stops all receipt reads and preserves unknown outcomes', async () => {
  const stop = new AbortController();
  const policy = commitStatusPolicy({}, () => stop.signal);
  const checks = [];
  const observe = (signal) => {
    checks.push(signal);
    return new Promise(() => {});
  };
  const first = checkCommitStatus(policy, observe, new AbortController().signal);
  const second = checkCommitStatus(policy, observe);
  const reason = new Error('verification expired');
  stop.abort(reason);
  for (const result of await Promise.all([first, second, checkCommitStatus(policy, observe)])) {
    assert.equal(result.cause, reason);
  }
  assert.equal(checks.length, 2);
  assert.ok(checks.every((signal) => signal.aborted));
  const broken = commitStatusPolicy({}, () => { throw reason; });
  assert.equal((await checkCommitStatus(broken, observe)).cause, reason);
});

test('waits before rebasing a stale local append', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-commit-retry-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const stale = await LocalTable.create(directory, schema, {
    formatVersion: 3,
    properties: retryProperties,
  });
  await stale.append([{ id: 1n }]);
  const started = performance.now();
  const rebased = await stale.append([{ id: 2n }], { retries: 1 });
  assert.ok(performance.now() - started >= 78);
  assert.deepEqual(
    (await Array.fromAsync(rebased.scan())).map((row) => row.id).sort(),
    [1n, 2n],
  );
});

test(
  'rebases a staged local append across schema and partition evolution',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-schema-retry-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const original = {
      ...schema,
      fields: [{ ...schema.fields[0], type: 'int' }],
    };
    const partitionField = {
      'source-id': 1,
      'field-id': 1000,
      name: 'p',
      transform: 'identity',
    };
    for (const formatVersion of [1, 2, 3]) {
      const stale = await LocalTable.create(
        join(directory, String(formatVersion)),
        original,
        {
          formatVersion,
          properties: { 'commit.retry.min-wait-ms': '0' },
          partitionSpec: { 'spec-id': 0, fields: [partitionField] },
        },
      );
      let newer = await stale.updatePartitionSpec(
        formatVersion === 1 ? [{ ...partitionField, transform: 'void' }] : [],
      );
      newer = await newer.updateSchema({
        ...evolvedSchema,
        fields: [
          { ...evolvedSchema.fields[0], name: 'renamed' },
          evolvedSchema.fields[1],
        ],
      });
      newer = await newer.append([{ renamed: 3_000_000_000n, label: 'new' }]);
      const written = [];
      const table = await stale.append([{ id: 7 }], {
        format: 'avro',
        retries: 1,
        onProgress(event) {
          if (
            event.phase === 'file' &&
            event.path.endsWith('.avro') &&
            event.path.includes('/data/')
          ) {
            written.push(event.path);
          }
        },
      });
      const byId = (a, b) => (a.renamed < b.renamed ? -1 : 1);
      assert.deepEqual((await Array.fromAsync(table.scan())).sort(byId), [
        { renamed: 7n, label: null },
        { renamed: 3_000_000_000n, label: 'new' },
      ]);
      const staged = (await table.planFiles()).find(
        (task) => task.specId === 0,
      );
      assert.deepEqual(written, [staged.file.path]);
      assert.deepEqual(staged.file.partition, { p: 7 });
      assert.equal(
        table.metadata.snapshots.at(-1)['schema-id'],
        newer.schema['schema-id'],
      );
      assert.equal(
        table.metadata.snapshots.at(-1)['parent-snapshot-id'],
        newer.metadata['current-snapshot-id'],
      );
      if (formatVersion === 3) {
        const rows = (
          await Array.fromAsync(table.scan({ lineage: true }))
        ).sort(byId);
        assert.deepEqual(
          rows.map((row) => [row._row_id, row._last_updated_sequence_number]),
          [
            [1n, 2n],
            [0n, 1n],
          ],
        );
      }
    }
  },
);

test(
  'cleans a failed append when concurrent expiration removes its unused spec',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-expired-spec-retry-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const stale = await LocalTable.create(directory, schema, {
      formatVersion: 3,
      properties: { 'commit.retry.min-wait-ms': '0' },
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 1,
            'field-id': 1000,
            name: 'p',
            transform: 'identity',
          },
        ],
      },
    });
    let updated = await stale.updatePartitionSpec([]);
    updated = await updated.append([{ id: 2n }]);
    updated = await updated.append([{ id: 3n }]);
    updated = await updated.expireSnapshots({
      olderThan: Number.MAX_SAFE_INTEGER,
      retainLast: 1,
      cleanExpiredMetadata: true,
    });
    assert.deepEqual(
      updated.metadata['partition-specs'].map((spec) => spec['spec-id']),
      [1],
    );

    await assert.rejects(
      stale.append([{ id: 1n }], { format: 'avro', retries: 1 }),
      /Original partition spec 0 is unavailable during append/,
    );
    assert.ok(
      (await readdir(join(directory, 'data'), { recursive: true })).every(
        (name) => !name.endsWith('.avro'),
      ),
    );
    assert.equal(
      (await stale.refresh()).metadataLocation,
      updated.metadataLocation,
    );
  },
);

test(
  'backs off REST commit conflicts and observes the count and timeout',
  async () => {
    const identifier = { namespace: ['demo'], name: 'events' };
    const files = new Map();
    const attempts = [];
    const state = createMetadata('memory://tables/events', schema, {
      formatVersion: 3,
      properties: { ...retryProperties },
    });
    const response = (body, status = 200) =>
      new Response(stringifyIcebergJson(body), { status });
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => ({
        async read(path) {
          return files.get(path);
        },
        async write(path, bytes) {
          files.set(path, bytes);
        },
        async delete(path) {
          files.delete(path);
        },
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        assert.equal(url.pathname, '/v1/namespaces/demo/tables/events');
        if (request.method === 'GET') {
          return response({
            metadata: state,
            'metadata-location': 'memory://tables/events/v1.json',
          });
        }
        assert.equal(request.method, 'POST');
        attempts.push(performance.now());
        return response(
          {
            error: { type: 'CommitFailedException', message: 'known conflict' },
          },
          409,
        );
      },
    });

    const append = async (options, expectedGaps) => {
      attempts.length = 0;
      await assert.rejects(
        catalog.append(identifier, [{ id: 1n }], {
          format: 'avro',
          ...options,
        }),
        (error) => error instanceof RestCatalogError && error.status === 409,
      );
      assert.equal(attempts.length, expectedGaps.length + 1);
      for (const [index, expected] of expectedGaps.entries()) {
        assert.ok(attempts[index + 1] - attempts[index] >= expected - 2);
      }
      assert.equal(files.size, 0);
    };
    await append({}, [80, 80, 80]);
    await append({ retries: 0 }, []);
    state.properties['commit.retry.total-timeout-ms'] = '0';
    await append({}, [80]);
  },
);

test(
  'rebases a staged REST append after a schema change and removes superseded metadata files',
  async () => {
    const identifier = { namespace: ['demo'], name: 'events' };
    const files = new Map();
    const calls = [];
    const original = createMetadata('memory://tables/events', schema, {
      formatVersion: 3,
      properties: { 'commit.retry.min-wait-ms': '0' },
    });
    const updated = {
      ...original,
      schemas: [schema, evolvedSchema],
      'current-schema-id': 1,
      'last-column-id': 2,
    };
    let committed;
    const manifests = [];
    const response = (body, status = 200) =>
      new Response(stringifyIcebergJson(body), { status });
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => ({
        async read(path) {
          return files.get(path);
        },
        async write(path, bytes) {
          files.set(path, bytes);
        },
        async delete(path) {
          files.delete(path);
        },
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return response({});
        }
        assert.equal(url.pathname, '/v1/namespaces/demo/tables/events');
        calls.push(request.method);
        if (request.method === 'GET') {
          const refreshed = calls.includes('POST');
          return response({
            metadata: committed ?? (refreshed ? updated : original),
            'metadata-location': refreshed
              ? 'memory://tables/events/v2.json'
              : 'memory://tables/events/v1.json',
          });
        }
        assert.equal(request.method, 'POST');
        const body = parseIcebergJson(request.body);
        const { snapshot } = body.updates.find(
          (update) => update.action === 'add-snapshot',
        );
        manifests.push(snapshot['manifest-list']);
        if (manifests.length === 1) {
          return response(
            {
              error: {
                type: 'CommitFailedException',
                message: 'schema changed',
              },
            },
            409,
          );
        }
        assert.equal(
          body.requirements.find(
            (item) => item.type === 'assert-current-schema-id',
          )['current-schema-id'],
          1,
        );
        assert.equal(snapshot['schema-id'], 1);
        const head = snapshot['snapshot-id'];
        committed = {
          ...updated,
          snapshots: [snapshot],
          refs: { main: { type: 'branch', 'snapshot-id': head } },
          'current-snapshot-id': head,
          'last-updated-ms': snapshot['timestamp-ms'],
          'last-sequence-number': snapshot['sequence-number'],
          'next-row-id': snapshot['first-row-id'] + snapshot['added-rows'],
        };
        return response({
          metadata: committed,
          'metadata-location': 'memory://tables/events/v3.json',
        });
      },
    });

    await catalog.append(identifier, [{ id: 1n }], {
      format: 'avro',
      retries: 1,
    });
    assert.deepEqual(calls, ['GET', 'POST', 'GET', 'GET', 'POST']);
    assert.equal(files.has(manifests[0]), false);
    assert.equal(files.has(manifests[1]), true);
    assert.equal(files.size, 3);
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(identifier, { planning: 'client' })),
      [{ id: 1n, label: null }],
    );
  },
);
