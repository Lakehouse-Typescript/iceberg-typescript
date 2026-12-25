import { DictionaryVector, writeIPCStream } from 'arrow-typescript';
import type { ArrowBatch } from './index.js';

export async function* writeArrowIPC(
  batches: AsyncGenerator<ArrowBatch, void, unknown>,
  signal?: AbortSignal,
): AsyncGenerator<Uint8Array, void, unknown> {
  // The scan always emits a batch, including for an empty result. Its schema
  // and physical string encodings define the stream before any later file I/O.
  try {
    signal?.throwIfAborted();
    const first = await batches.next();
    if (first.done) {
      return;
    }
    const { schema, columns } = first.value;
    const dictionaryColumns = schema.fields
      .filter((_, i) => columns[i] instanceof DictionaryVector)
      .map(({ name }) => name);
    async function* records(batch: ArrowBatch) {
      yield batch;
      yield* batches;
    }
    const stream: AsyncGenerator<Uint8Array, void, unknown> =
      writeIPCStream(schema, records(first.value), { dictionaryColumns });
    for await (const chunk of stream) {
      signal?.throwIfAborted();
      yield chunk;
    }
  } finally {
    await batches.return();
  }
}
