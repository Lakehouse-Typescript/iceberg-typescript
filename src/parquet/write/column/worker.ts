import { requiredValue } from '../../../required-value.js';
import { parentPort } from 'node:worker_threads';
import {
  encodeColumnFragment,
  encodeParquetPartition,
} from './fragments.js';
import type { ParquetWriteJob } from './fragments.js';

const port = requiredValue(parentPort, "reader parentPort value");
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
