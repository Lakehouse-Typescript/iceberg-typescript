import { readLimit } from './read-limits.js';

export const readAheadBufferBudget = Symbol('scan read-ahead buffer budget');
export const readAheadDemand = Symbol('scan read-ahead demand');

/** Marks the file the scan is ready to consume. */
export class ReadAheadDemand {
  private requested = false;
  private readonly ready = Promise.withResolvers<void>();
  prefetchedParquet: Buffer | undefined;

  constructor(
    private readonly signal: AbortSignal,
    readonly decodeOnDemand = false,
  ) {}

  get needed(): boolean {
    return this.requested;
  }

  request(): void {
    this.requested = true;
    this.ready.resolve();
  }

  async wait(): Promise<void> {
    const { signal } = this;
    signal.throwIfAborted();
    if (this.requested) {
      return;
    }
    const { promise, reject } = Promise.withResolvers<never>();
    const cancel = () => reject(signal.reason);
    signal.addEventListener('abort', cancel, { once: true });
    try {
      await Promise.race([this.ready.promise, promise]);
      signal.throwIfAborted();
    } finally {
      signal.removeEventListener('abort', cancel);
    }
  }
}

export class ReadAheadBufferBudget {
  private reserved = 0;
  private readonly backing = new Map<
    ArrayBufferLike, { bytes: number; references: number }
  >();

  constructor(private readonly limit: number) {}

  canReserve(bytes: number, headroom = 0): boolean {
    return bytes <= this.limit - this.reserved - headroom;
  }

  tryReserve(bytes: number, headroom = 0): (() => void) | undefined {
    if (!this.canReserve(bytes, headroom)) {
      return;
    }
    this.reserved += bytes;
    let held = true;
    return () => {
      if (held) {
        this.reserved -= bytes;
        held = false;
      }
    };
  }

  tryRetain(
    buffers: ReadonlySet<ArrayBufferLike>, expansionBytes: number,
  ): (() => void) | undefined {
    const available = this.limit - this.reserved;
    let bytes = expansionBytes;
    if (bytes > available) {
      return;
    }
    for (const buffer of buffers) {
      if (!this.backing.has(buffer)) {
        bytes += buffer.byteLength;
        if (bytes > available) {
          return;
        }
      }
    }
    this.reserved += bytes;
    for (const buffer of buffers) {
      const entry = this.backing.get(buffer);
      if (entry) {
        entry.references++;
      } else {
        this.backing.set(buffer, { bytes: buffer.byteLength, references: 1 });
      }
    }
    let held = true;
    return () => {
      if (held) {
        this.reserved -= expansionBytes;
        for (const buffer of buffers) {
          const entry = this.backing.get(buffer);
          if (entry && --entry.references === 0) {
            this.reserved -= entry.bytes;
            this.backing.delete(buffer);
          }
        }
        held = false;
      }
    };
  }
}

export function createReadAheadBufferBudget(
  limit?: number,
): ReadAheadBufferBudget | undefined {
  if (limit !== undefined) {
    return new ReadAheadBufferBudget(
      readLimit(limit, Infinity, 'readAheadBufferBytes'),
    );
  }
}
