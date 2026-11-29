import { AsyncByteQueue } from 'apache-arrow/io/stream';
import { RecordBatchStreamWriter } from 'apache-arrow/ipc/writer';
import type { ArrowBatch, ArrowColumns } from './index.js';

class IpcByteQueue extends AsyncByteQueue {
  takeChunks(): Uint8Array[] {
    return this._values.splice(0);
  }
}

export async function* writeArrowIPC(
  batches: AsyncIterable<ArrowBatch, unknown, unknown>,
  signal?: AbortSignal,
): AsyncGenerator<Uint8Array, void, unknown> {
  const sink = new IpcByteQueue();
  const writer = new RecordBatchStreamWriter<ArrowColumns>().reset(sink);
  try {
    for await (const batch of batches) {
      signal?.throwIfAborted();
      writer.write(batch);
      for (const chunk of sink.takeChunks()) {
        signal?.throwIfAborted();
        yield chunk;
      }
    }
    signal?.throwIfAborted();
    writer.finish();
    yield* sink.takeChunks();
  } finally {
    sink.close();
  }
}
