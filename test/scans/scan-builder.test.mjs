import assert from 'node:assert/strict';
import { test } from 'node:test';
import { TableScan } from 'iceberg-typescript/scan';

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

test('a table scan gets a fresh row stream for each async iteration', async () => {
  const expected = [{ id: 1 }, { id: 2 }];
  const { scan, rowStreamCount } = createScan(expected);

  assert.equal(scan[Symbol.asyncIterator](), scan);
  assert.deepEqual(await Array.fromAsync(scan), expected);
  assert.deepEqual(await Array.fromAsync(scan), expected);

  for await (const row of scan) {
    assert.deepEqual(row, expected[0]);
    break;
  }
  assert.deepEqual(await Array.fromAsync(scan), expected);
  assert.equal(rowStreamCount(), 4);

  const mixed = createScan(expected).scan;
  assert.deepEqual(await mixed.next(), {
    value: expected[0],
    done: false,
  });
  assert.deepEqual(await Array.fromAsync(mixed), [expected[1]]);
});
