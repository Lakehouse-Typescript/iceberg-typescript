import { IcebergError } from '../../errors.js';
import { writeInput } from '../control.js';
import type { DataFileBuffer } from './buffer.js';

// Versioned across independently installed writers and SQL providers.
const columns = Symbol.for('iceberg-typescript.write-columns.v1');

interface ColumnInput {
  readonly names: readonly string[];
  batches(): AsyncIterable<{
    readonly rowCount: number;
    get(row: number, column: number): unknown;
  }, unknown, unknown>;
}

function isColumnInput(value: unknown): value is ColumnInput {
  return typeof value === 'object' && value !== null &&
    'names' in value && Array.isArray(value.names) &&
    'batches' in value && typeof value.batches === 'function';
}

export async function bufferColumnInput(
  buffer: DataFileBuffer,
  rows: object,
  signal: AbortSignal | undefined,
): Promise<boolean> {
  const input = columns in rows ? rows[columns] : undefined;
  if (!isColumnInput(input) || !buffer.flatRows?.matchesColumns(input.names)) {
    return false;
  }
  const names = [...input.names];
  for await (const batch of writeInput(input.batches(), signal)) {
    const { rowCount } = batch;
    if (!Number.isSafeInteger(rowCount) || rowCount < 0) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Invalid write batch row count',
      );
    }
    let offset = 0;
    await buffer.addColumns({
      names,
      rowCount,
      appendTo(targets, count) {
        const end = offset + count;
        for (; offset < end; offset++) {
          signal?.throwIfAborted();
          let slot = 0;
          for (const target of targets) {
            target.push(batch.get(offset, slot++));
          }
        }
      },
    });
  }
  return true;
}
