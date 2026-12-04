import { withIcebergErrorCode } from '../../errors.js';

export type FileLocations =
  Iterable<string, unknown, unknown> | AsyncIterable<string, unknown, unknown>;

const individualDeleteBatchSize = 32;

/** Attempt every batch and preserve the delegate's failures for the caller. */
export async function deleteFileBatches(
  locations: FileLocations,
  batchSize: number,
  remove: (batch: readonly string[]) => Promise<void>,
  signal?: AbortSignal,
): Promise<void> {
  const errors: unknown[] = [];
  let batch: string[] = [];
  const flush = async (): Promise<void> => {
    signal?.throwIfAborted();
    const files = batch;
    batch = [];
    try {
      await remove(files);
    } catch (error) {
      errors.push(error);
    }
    signal?.throwIfAborted();
  };
  signal?.throwIfAborted();
  for await (const location of locations) {
    signal?.throwIfAborted();
    batch.push(location);
    if (batch.length === batchSize) {
      await flush();
    }
  }
  if (batch.length) {
    await flush();
  }
  if (errors.length) {
    throw withIcebergErrorCode(
      new AggregateError(errors, 'File deletion failed'),
      'FILE_DELETE_INCOMPLETE',
    );
  }
}

export function deleteIndividualFiles(
  locations: FileLocations,
  remove: (location: string) => Promise<void>,
  signal?: AbortSignal,
): Promise<void> {
  return deleteFileBatches(
    locations,
    individualDeleteBatchSize,
    async (files) => {
      const results = await Promise.allSettled(
        files.map(async (path) => remove(path)),
      );
      const errors: unknown[] = [];
      for (const result of results) {
        if (result.status === 'rejected') {
          errors.push(result.reason);
        }
      }
      if (errors.length) {
        throw withIcebergErrorCode(
          new AggregateError(errors, 'One or more files could not be deleted'),
          'FILE_DELETE_INCOMPLETE',
        );
      }
    },
    signal,
  );
}
