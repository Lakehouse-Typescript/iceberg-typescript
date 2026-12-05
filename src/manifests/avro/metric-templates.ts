import { bytesPerKibibyte } from '../../units/bytes.js';
import { manifestMetricFields } from '../wire.js';

export type MetricValue = bigint | Uint8Array;

const maxSharedMetricPatternBytes = bytesPerKibibyte;

export class MetricTemplate {
  private readonly counts?: Map<number, MetricValue>;
  private readonly bounds?: { bytes: Buffer; positions: Int32Array };

  constructor(
    readonly items: number,
    values: Map<number, MetricValue>,
    isBound: boolean,
  ) {
    if (!isBound) {
      this.counts = values;
      return;
    }
    const positions = new Int32Array(values.size * 2 + 1);
    const chunks: Uint8Array[] = [];
    let index = 0;
    let size = 0;
    for (const [id, bytes] of values) {
      if (typeof bytes === 'bigint') {
        throw new TypeError('Expected a binary manifest metric');
      }
      chunks.push(bytes);
      positions[index++] = size;
      positions[index++] = id;
      size += bytes.length;
    }
    positions[index] = size;
    // Keep shared bytes out of the Buffer pool used by caller-owned copies.
    const bytes = Buffer.allocUnsafeSlow(size);
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.length;
    }
    this.bounds = { bytes, positions };
  }

  materialize(): Map<number, MetricValue> {
    if (!this.bounds) {
      return new Map(this.counts);
    }
    const { bytes, positions } = this.bounds;
    const owned = Buffer.from(bytes);
    const copy = new Map<number, MetricValue>();
    for (let index = 0; index < positions.length - 1; index += 2) {
      const id = positions[index + 1];
      if (id !== undefined) {
        copy.set(id, owned.subarray(positions[index], positions[index + 2]));
      }
    }
    return copy;
  }
}

interface MetricPattern {
  bytes: Buffer;
  template?: MetricTemplate;
}

export class MetricPatterns {
  private first: MetricPattern | undefined;
  private second: MetricPattern | undefined;

  find(source: Buffer, start: number): MetricPattern | undefined {
    const first = this.first;
    if (first) {
      const { bytes } = first;
      const end = start + bytes.length;
      if (
        end <= source.length &&
        source[start] === bytes[0] &&
        source.compare(bytes, 0, bytes.length, start, end) === 0
      ) {
        return first;
      }
    }
    const second = this.second;
    if (second) {
      const { bytes } = second;
      const end = start + bytes.length;
      if (
        end <= source.length &&
        source[start] === bytes[0] &&
        source.compare(bytes, 0, bytes.length, start, end) === 0
      ) {
        return second;
      }
    }
  }

  remember(source: Buffer, start: number, end: number, items: number): void {
    const size = end - start;
    if (this.second || items < 4 || end > source.length ||
        size > maxSharedMetricPatternBytes) {
      return;
    }
    const bytes = Buffer.allocUnsafeSlow(size);
    source.copy(bytes, 0, start, end);
    const pattern = { bytes };
    if (this.first) {
      this.second = pattern;
    } else {
      this.first = pattern;
    }
  }
}

export interface PendingMetrics {
  values: unknown[];
  mask: number;
}

const pendingMetrics = new WeakMap<object, PendingMetrics>();

export function rememberMetrics(file: object, pending: PendingMetrics): void {
  pendingMetrics.set(file, pending);
}

export function metricProperty(
  name: string, index: number,
): PropertyDescriptor {
  const fixedValues = new WeakMap<object, unknown>();
  const bit = 1 << index;

  function store(file: object, value: unknown) {
    if (!Reflect.defineProperty(file, name, {
      value, enumerable: true, configurable: true, writable: true,
    })) {
      // A frozen or sealed descriptor still owns its Map.
      fixedValues.set(file, value);
    }
  }
  return {
    enumerable: true,
    configurable: true,
    get(this: object) {
      const pending = pendingMetrics.get(this);
      if (pending && (pending.mask & bit)) {
        const value = pending.values[index];
        if (value instanceof MetricTemplate) {
          return (pending.values[index] = value.materialize());
        }
        return value;
      }
      if (fixedValues.has(this)) {
        return fixedValues.get(this);
      }
      const value = new Map<number, never>();
      store(this, value);
      return value;
    },
    set(this: object, value: unknown) {
      if (Object.isFrozen(this)) {
        throw new TypeError(`Cannot assign frozen file metric ${name}`);
      }
      const pending = pendingMetrics.get(this);
      if (pending && (pending.mask & bit)) {
        pending.values[index] = value;
      } else {
        store(this, value);
      }
    },
  };
}

export const metricReaders = manifestMetricFields.map((metric, index) => ({
  property: metric[0],
  id: metric[2],
  keyId: metric[3],
  valueId: metric[4],
  kind: metric[5],
  index,
  deferred: metricProperty(metric[0], index),
}));
