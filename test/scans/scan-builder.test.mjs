import assert from 'node:assert/strict';
import { test } from 'node:test';
import { IcebergTableScan, TableScan } from 'iceberg-typescript/scan';

function createScan(rows) {
  let rowStreams = 0;
  const empty = async function* () {};
  const executor = {
    rows() {
      rowStreams += 1;
      return (async function* () {
        yield* rows;
      })();
    },
    rowBatches: empty,
    columns: empty,
  };
  return {
    scan: new TableScan(executor, {}),
    rowStreamCount: () => rowStreams,
  };
}

test('explicit snapshot selections require a signed 64-bit integer', () => {
  const { scan } = createScan([]);
  for (const id of [
    undefined, null, '1', NaN, Infinity, 1.5,
    Number.MAX_SAFE_INTEGER + 1, 1n << 63n, -(1n << 63n) - 1n,
  ]) {
    assert.throws(() => scan.useSnapshot(id), {
      icebergCode: 'INVALID_ARGUMENT',
      message: /snapshotId/u,
    });
  }
  for (const id of [0, 42, 42n, -(1n << 63n), (1n << 63n) - 1n]) {
    assert.doesNotThrow(() => scan.useSnapshot(id));
  }
});

test('a table scan gets a fresh row stream for each async iteration', async () => {
  const expected = [{ id: 1 }, { id: 2 }];
  const { scan, rowStreamCount } = createScan(expected);

  const firstIteration = scan[Symbol.asyncIterator]();
  assert.notEqual(firstIteration, scan);
  assert.deepEqual(await Array.fromAsync(firstIteration), expected);
  assert.deepEqual(await Array.fromAsync(scan), expected);
  const [left, right] = await Promise.all([
    Array.fromAsync(scan), Array.fromAsync(scan),
  ]);
  assert.deepEqual(left, expected);
  assert.deepEqual(right, expected);

  for await (const row of scan) {
    assert.deepEqual(row, expected[0]);
    break;
  }
  assert.deepEqual(await Array.fromAsync(scan), expected);
  assert.equal(rowStreamCount(), 6);

  const mixed = createScan(expected).scan;
  assert.deepEqual(await mixed.next(), {
    value: expected[0],
    done: false,
  });
  assert.deepEqual(await Array.fromAsync(mixed), expected);
  assert.deepEqual(await mixed.next(), {
    value: expected[1],
    done: false,
  });
});

test('scan builders copy options and resolve mutually exclusive selections',
  async () => {
    const calls = [];
    const executor = {
      rows(options) {
        calls.push(['rows', options]);
        return (async function* () { yield { id: 1, enabled: true }; })();
      },
      rowBatches(options) {
        calls.push(['rowBatches', options]);
        return (async function* () { yield [{ id: 1 }]; })();
      },
      columns(options) {
        calls.push(['columns', options]);
        return (async function* () { yield { id: [1] }; })();
      },
      async planFiles(options) {
        calls.push(['planFiles', options]);
        return ['file'];
      },
      async planTasks(options) {
        calls.push(['planTasks', options]);
        return [['file']];
      },
    };
    const input = {
      columns: ['id'],
      statsFields: ['id'],
      where: { op: 'true' },
      ref: 'old',
      asOf: 5,
      filter: (row) => row.id > 0,
    };
    const scan = new IcebergTableScan(executor, input);
    const expression = { op: 'eq', column: 'id', value: 1 };
    assert.throws(() => scan.filter(expression), {
      name: 'TypeError',
      message: /Use where\(\) for Iceberg expressions/u,
    });
    input.columns.push('mutated');
    input.statsFields.push('mutated');
    input.where.op = 'false';

    const runtime = { op: 'runtime', evaluate: (row) => row.id === 1 };
    const configured = scan
      .select(['id'])
      .where({ op: 'and', predicates: [{ op: 'false' }, runtime] })
      .filter((row) => row.enabled)
      .limit(20n)
      .minRowsRequested(10n)
      .batchSize(4)
      .caseSensitive(false)
      .useSnapshot(8n);
    await Array.fromAsync(configured.rows());
    const options = calls[0][1];
    assert.deepEqual(options.columns, ['id']);
    assert.deepEqual(options.statsFields, ['id']);
    assert.equal(options.where.op, 'and');
    assert.equal(options.where.predicates.length, 2);
    const copied = options.where.predicates[1].predicates[1];
    assert.notEqual(copied, runtime);
    assert.equal(copied.evaluate({ id: 1 }), true);
    assert.equal(options.snapshotId, 8n);
    assert.equal(options.ref, undefined);
    assert.equal(options.asOf, undefined);
    assert.equal(options.limit, 20n);
    assert.equal(options.minRowsRequested, 10n);
    assert.equal(options.batchSize, 4);
    assert.equal(options.caseSensitive, false);
    assert.equal(options.filter({ id: 1, enabled: true }), true);
    assert.equal(options.filter({ id: 1, enabled: false }), false);
    assert.equal(options.filter({ id: 0, enabled: true }), false);

    const byRef = configured.useRef('branch');
    const byTimestamp = byRef.asOf(12);
    assert.equal((await byRef.rows().next()).value.id, 1);
    assert.equal((await byTimestamp.rows().next()).value.id, 1);
    assert.equal(calls[1][1].snapshotId, undefined);
    assert.equal(calls[1][1].ref, 'branch');
    assert.equal(calls[1][1].asOf, undefined);
    assert.equal(calls[2][1].snapshotId, undefined);
    assert.equal(calls[2][1].ref, undefined);
    assert.equal(calls[2][1].asOf, 12);

    assert.deepEqual(await Array.fromAsync(configured.rowBatches()), [[
      { id: 1 },
    ]]);
    assert.deepEqual(
      await Array.fromAsync(configured.columns()), [{ id: [1] }],
    );
    assert.deepEqual(await configured.planFiles({}), ['file']);
    assert.deepEqual(await configured.planTasks({}), [['file']]);
    assert.deepEqual(calls.slice(-4).map(([method]) => method), [
      'rowBatches', 'columns', 'planFiles', 'planTasks',
    ]);
  });

test('scan iteration forwards return and throw and closes after failures',
  async () => {
    const returned = createScan([1, 2]).scan;
    assert.deepEqual(await returned.next(), { value: 1, done: false });
    assert.deepEqual(await returned.return('stop'), {
      value: 'stop',
      done: true,
    });
    assert.deepEqual(await returned.next(), { value: undefined, done: true });

    const error = new Error('consumer stopped');
    const recoveredExecutor = {
      async *rows() {
        try {
          yield 1;
        } catch (thrown) {
          yield thrown.message;
        }
        yield 2;
      },
      rowBatches: async function* () {},
      columns: async function* () {},
    };
    const recovered = new TableScan(recoveredExecutor, {});
    assert.deepEqual(await recovered.next(), { value: 1, done: false });
    assert.deepEqual(await recovered.throw(error), {
      value: 'consumer stopped',
      done: false,
    });
    assert.deepEqual(await recovered.next(), { value: 2, done: false });

    const failed = new TableScan({
      async *rows() { yield await Promise.reject(error); },
      rowBatches: async function* () {},
      columns: async function* () {},
    }, {});
    await assert.rejects(failed.next(), error);
    assert.deepEqual(await failed.next(), { value: undefined, done: true });
  });

test('withReadLimits merges budgets into an independent scan', async () => {
  const calls = [];
  const executor = {
    async planFiles(options) {
      calls.push(options);
      return [];
    },
  };
  const original = new IcebergTableScan(executor, {
    readLimits: { inFlightReadBytes: 4096, parquetPageValues: 20 },
  }).select(['id']).limit(1);
  let reads = 0;
  const patch = {
    get parquetPageValues() {
      reads++;
      return 10;
    },
    avroBlockRecords: 3,
  };
  const updated = original.withReadLimits(patch);
  patch.avroBlockRecords = 9;
  const next = updated.withReadLimits({ puffinBlobBytes: 1024 });
  assert.throws(() => next.withReadLimits({ avroBlockRecords: 0 }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  assert.throws(() => next.withReadLimits({ parquetPageVales: 1 }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  for (const scan of [original, updated, next]) {
    await scan.planFiles();
  }
  const first = { inFlightReadBytes: 4096, parquetPageValues: 20 };
  const second = { ...first, parquetPageValues: 10, avroBlockRecords: 3 };
  assert.deepEqual(calls.map((options) => options.readLimits), [
    first, second, { ...second, puffinBlobBytes: 1024 },
  ]);
  assert.equal(reads, 1);
  assert.deepEqual(calls[2].columns, ['id']);
  assert.equal(calls[2].limit, 1);
  await next.withOptions({ readLimits: { avroBlockRecords: 2 } }).planFiles();
  assert.deepEqual(calls[3].readLimits, { avroBlockRecords: 2 });
});
