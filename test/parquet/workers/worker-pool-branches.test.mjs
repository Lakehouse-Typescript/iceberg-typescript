import assert from 'node:assert/strict';
import { once } from 'node:events';
import { availableParallelism } from 'node:os';
import { setImmediate } from 'node:timers/promises';
import test from 'node:test';
import { Worker } from 'node:worker_threads';
import {
  decodeFlatParquetInWorker,
  enableParquetWorkers,
} from '../../../dist/parquet/read/worker-pool.js';

test(
  'falls back when a Parquet worker returns a message error or rejects a job',
  { skip: availableParallelism() < 2 || typeof Deno !== 'undefined' },
  async (t) => {
    const originalPostMessage = Worker.prototype.postMessage;
    const originalUnref = Worker.prototype.unref;
    const workers = [];
    const ready = [];
    let failure;
    Worker.prototype.unref = function () {
      if (!workers.includes(this)) {
        workers.push(this);
        ready.push(once(this, 'message'));
      }
      return this;
    };
    Worker.prototype.postMessage = function (message, transferList) {
      if (message?.ranges && failure) {
        const current = failure;
        failure = undefined;
        if (current === 'messageerror') {
          this.emit('messageerror', new Error('invalid worker reply'));
          return;
        }
        throw new Error('worker rejected the job');
      }
      return originalPostMessage.call(this, message, transferList);
    };
    t.after(async () => {
      Worker.prototype.postMessage = originalPostMessage;
      Worker.prototype.unref = originalUnref;
      await Promise.all(workers.map((worker) => worker.terminate()));
    });

    enableParquetWorkers();
    const bytes = Uint8Array.of(0, 0);
    const ranges = [0, 1].map((offset) => ({
      offset,
      end: offset + 1,
      rowStart: 0,
      rowEnd: 1,
      column: { type: 'INT32' },
      element: { type: 'int' },
    }));
    async function startWorker() {
      const index = workers.length;
      assert.equal(decodeFlatParquetInWorker(
        bytes, 0, ranges, false, undefined, undefined, 1,
      ), undefined);
      while (workers.length === index) {
        await setImmediate();
      }
      await ready[index];
      return workers[index];
    }
    const worker = await startWorker();

    failure = 'messageerror';
    const messageError = decodeFlatParquetInWorker(
      bytes, 0, ranges, false, undefined, undefined, 1,
    );
    assert.ok(messageError);
    const exited = once(worker, 'exit');
    assert.equal(await messageError, undefined);
    await exited;

    await startWorker();
    failure = 'throw';
    const dispatchError = decodeFlatParquetInWorker(
      bytes, 0, ranges, false, undefined, undefined, 1,
    );
    assert.ok(dispatchError);
    assert.equal(await dispatchError, undefined);
  },
);

test(
  'disables Parquet workers when a worker exits during startup',
  { skip: availableParallelism() < 2 },
  async (t) => {
    const originalUnref = Worker.prototype.unref;
    let worker;
    let exited;
    Worker.prototype.unref = function () {
      if (!worker) {
        worker = this;
        exited = once(this, 'exit');
        void this.terminate();
      }
      return this;
    };
    t.after(async () => {
      Worker.prototype.unref = originalUnref;
      if (worker) {
        await worker.terminate();
      }
    });

    enableParquetWorkers();
    const bytes = Uint8Array.of(0, 0);
    const ranges = [0, 1].map((offset) => ({
      offset,
      end: offset + 1,
      rowStart: 0,
      rowEnd: 1,
      column: { type: 'INT32' },
      element: { type: 'int' },
    }));
    assert.equal(decodeFlatParquetInWorker(
      bytes, 0, ranges, false, undefined, undefined, 1,
    ), undefined);
    while (!worker) {
      await setImmediate();
    }
    await exited;

    let requested = false;
    assert.equal(decodeFlatParquetInWorker(
      bytes, 0, ranges, false, undefined, () => { requested = true; }, 1,
    ), undefined);
    assert.equal(requested, false);
  },
);
