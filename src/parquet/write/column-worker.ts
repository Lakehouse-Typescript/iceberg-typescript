import { IcebergError } from '../../errors.js';
import { parentPort } from 'node:worker_threads';
import {
  encodeColumnFragment,
  encodeParquetPartition,
} from './column-fragments.js';
import type { ParquetWriteJob } from './column-fragments.js';

const port = parentPort;
if (!port) {
  throw new IcebergError(
    'INTERNAL_ERROR',
    'Parquet writer requires a worker port',
  );
}
port.on('message', (input: ParquetWriteJob) => {
  try {
    const result = input.fullFile
      ? encodeParquetPartition(input)
      : encodeColumnFragment(input);
    port.postMessage(result, result ? [result.bytes.buffer] : []);
  } catch {
    port.postMessage(undefined);
  }
});
port.postMessage({ ready: true });
