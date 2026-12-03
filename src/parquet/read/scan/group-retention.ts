import { IcebergError } from '../../../errors.js';
import { isArray, isRecord } from '../../../metadata/schema/values.js';
import type { ReadAheadBufferBudget } from '../../../io/read/ahead-budget.js';
import { deferredUtf8Backing } from '../../../rows/packed-utf8.js';

export class ParquetReadAheadCapacityError
  extends IcebergError<'DATA_SIZE_LIMIT'> {
  constructor() {
    super('DATA_SIZE_LIMIT', 'Parquet read-ahead buffer allowance exhausted');
  }
}

export interface ParquetGroupRetention {
  speculative(): boolean;
  canReadTogether(length: number): boolean;
  read<Bytes extends ArrayBuffer | Uint8Array>(
    length: number,
    load: () => Bytes | Promise<Bytes>,
  ): Promise<Bytes>;
  retain(value: unknown): void;
  transient(): ParquetGroupRetention;
  release(): void;
}

export function parquetGroupRetention(
  budget: ReadAheadBufferBudget,
  speculative: () => boolean,
): ParquetGroupRetention {
  const seen = new WeakSet<object>();
  let buffers = new Set<ArrayBufferLike>();
  let expansionBytes = 0;
  const releases: (() => void)[] = [];
  function collect(value: unknown): void {
    if (typeof value !== 'object' || value === null || seen.has(value)) {
      return;
    }
    seen.add(value);
    if (ArrayBuffer.isView(value)) {
      if (!seen.has(value.buffer)) {
        seen.add(value.buffer);
        buffers.add(value.buffer);
      }
    } else if (
      value instanceof ArrayBuffer ||
      (typeof SharedArrayBuffer !== 'undefined' &&
        value instanceof SharedArrayBuffer)
    ) {
      buffers.add(value);
    } else if (isArray(value)) {
      for (const child of value) {
        collect(child);
      }
    } else if (value instanceof Map) {
      const entries: ReadonlyMap<unknown, unknown> = value;
      for (const [key, item] of entries) {
        collect(key);
        collect(item);
      }
    } else if (isRecord(value)) {
      const fields = Object.getOwnPropertyDescriptors(value);
      if (fields.data?.get || fields.valueOffsets?.get) {
        const backing = deferredUtf8Backing(value);
        if (backing) {
          collect(backing.dictionary);
          collect(backing.indexes);
          // A speculative predicate may expand the page before consumption.
          expansionBytes += backing.expansionBytes;
        }
      }
      for (const field of Object.values(fields)) {
        if ('value' in field) {
          const child: unknown = field.value;
          collect(child);
        }
      }
    }
  }
  function retain(value: unknown): void {
    if (!speculative()) {
      return;
    }
    collect(value);
    if (!buffers.size && !expansionBytes) {
      return;
    }
    const release = budget.tryRetain(buffers, expansionBytes);
    if (!release) {
      throw new ParquetReadAheadCapacityError();
    }
    releases.push(release);
    buffers = new Set();
    expansionBytes = 0;
  }
  return {
    speculative,
    canReadTogether: (length) => budget.canReserve(length),
    retain,
    async read(length, load) {
      if (!speculative()) {
        return load();
      }
      const release = budget.tryReserve(length);
      if (!release) {
        throw new ParquetReadAheadCapacityError();
      }
      try {
        const bytes = await load();
        if (bytes.byteLength !== length) {
          throw new IcebergError(
            'INVALID_RESPONSE', 'Unexpected Parquet byte count',
          );
        }
        release();
        retain(bytes);
        return bytes;
      } finally {
        release();
      }
    },
    transient() {
      return parquetGroupRetention(budget, speculative);
    },
    release(): void {
      for (const release of releases) {
        release();
      }
      releases.length = 0;
      buffers.clear();
      expansionBytes = 0;
    },
  };
}
