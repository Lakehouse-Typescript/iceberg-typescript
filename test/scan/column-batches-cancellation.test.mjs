import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ColumnBatchBuffer } from '../../dist/scan/output/batch-buffer.js';
import {
  selectedColumnBatches,
} from '../../dist/scan/output/column-batches.js';

function batches(controller, { size, rows, read }) {
  const buffer = new ColumnBatchBuffer(size);
  const layout = buffer.initialize(['id']);
  const source = {
    names: ['id'],
    rowCount: rows,
    readSelectedRow: read,
  };
  const selection = {
    stages: {},
    appendProjection(input, targets) {
      targets[0].push(input[0]);
    },
  };
  return selectedColumnBatches({
    buffer, source, layout, order: layout, signal: controller.signal,
  }, selection);
}

test('selected scans stop within a bounded window after cancellation', () => {
  const controller = new AbortController();
  let read = 0;
  const iterator = batches(controller, {
    size: 4096,
    rows: 8192,
    read() {
      if (++read === 12) {
        controller.abort();
      }
      return false;
    },
  });
  assert.throws(() => iterator.next(), { name: 'AbortError' });
  assert(read <= 1024);
});

test('selected scans check cancellation before yielding and when resumed', () => {
  const controller = new AbortController();
  const iterator = batches(controller, {
    size: 2,
    rows: 4,
    read(input) {
      input[0] = 1;
      return true;
    },
  });
  assert.equal(iterator.next().value.rowCount, 2);
  controller.abort();
  assert.throws(() => iterator.next(), { name: 'AbortError' });

  const second = new AbortController();
  const aborted = batches(second, {
    size: 2,
    rows: 2,
    read(input) {
      input[0] = 1;
      second.abort();
      return true;
    },
  });
  assert.throws(() => aborted.next(), { name: 'AbortError' });
});
