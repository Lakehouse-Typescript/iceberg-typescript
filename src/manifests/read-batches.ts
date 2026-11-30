import { IcebergError } from '../errors.js';
import { withReadSignal } from '../io/file-io.js';
import type { FileIO } from '../io/file-io.js';
import { readBudgetLimit } from '../io/read-budget.js';
import { bytesPerMebibyte } from '../units/bytes.js';

export type ManifestRead<T> = { length: bigint } & (
  { cached: T } | { read(io: FileIO): Promise<T | undefined> }
);

type ManifestReadResult<T> = { value: T | undefined } | { error: unknown };

async function readManifest<T>(
  io: FileIO, manifest: ManifestRead<T>,
): Promise<ManifestReadResult<T>> {
  try {
    const value = 'cached' in manifest ? manifest.cached :
      await manifest.read(io);
    return { value };
  } catch (error) {
    return { error };
  }
}

/**
 * Yields bounded reads in manifest order. Full plans can refill as they go.
 */
export async function* readManifestBatches<T>(
  io: FileIO,
  manifests: readonly ManifestRead<T>[],
  readers = 4,
  refill: 'batch' | 'rolling' = 'batch',
): AsyncGenerator<T, void, unknown> {
  const maxBytes = BigInt(
    Math.min(16 * bytesPerMebibyte, readBudgetLimit(io)),
  );
  const maxReaders = Math.max(1, readers);
  const pending: Promise<ManifestReadResult<T>>[] = [];
  let next = 0;
  let bytes = 0n;
  let complete = false;
  let scope: { io: FileIO; controller: AbortController } | undefined;
  try {
    for (const manifest of manifests) {
      if (!pending.length && 'cached' in manifest) {
        next++;
        yield manifest.cached;
        continue;
      }
      const limit = refill === 'rolling' || !pending.length
        ? maxReaders : pending.length;
      while (next < manifests.length && pending.length < limit) {
        const candidate = manifests[next];
        if (!candidate) {
          throw new IcebergError('INTERNAL_ERROR', 'Missing manifest read');
        }
        if (pending.length && bytes + candidate.length > maxBytes) {
          break;
        }
        if (!scope) {
          const controller = new AbortController();
          scope = { io: withReadSignal(io, controller.signal), controller };
        }
        pending.push(readManifest(scope.io, candidate));
        bytes += candidate.length;
        next++;
      }
      const read = await pending.shift();
      if (!read) {
        throw new IcebergError('INTERNAL_ERROR', 'Missing manifest read');
      }
      if ('error' in read) {
        throw read.error;
      }
      bytes -= manifest.length;
      if (read.value !== undefined) {
        yield read.value;
      }
    }
    complete = true;
  } finally {
    if (!complete && scope) {
      scope.controller.abort();
      await Promise.all(pending);
    }
  }
}
