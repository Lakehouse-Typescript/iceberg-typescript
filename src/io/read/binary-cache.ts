/** Packed byte values held privately by a decoded column cache. */
import { requiredValue } from '../../required-value.js';
export interface PackedBinaryValues {
  readonly offsets: Uint32Array;
  readonly payload: Uint8Array;
  readonly nulls?: Uint8Array;
  readonly asBuffer: boolean;
}

export function packBinaryValues(
  values: readonly unknown[],
  budget: number,
): { packed: PackedBinaryValues; bytes: number } | undefined {
  const offsetBytes = (values.length + 1) * 4;
  if (offsetBytes > budget) {
    return;
  }
  const offsets = new Uint32Array(values.length + 1);
  let nulls: Uint8Array | undefined;
  let asBuffer: boolean | undefined;
  let length = 0;
  for (let row = 0; row < values.length; row++) {
    const value = values[row];
    if (value === null) {
      (nulls ??= new Uint8Array(values.length))[row] = 1;
    } else {
      if (!(value instanceof Uint8Array)) {
        return;
      }
      const isBuffer = Buffer.isBuffer(value);
      if (asBuffer !== undefined && asBuffer !== isBuffer) {
        return;
      }
      asBuffer = isBuffer;
      length += value.byteLength;
      if (offsetBytes + length > budget) {
        return;
      }
    }
    offsets[row + 1] = length;
  }
  const bytes = offsetBytes + length + (nulls?.byteLength ?? 0);
  if (bytes > budget) {
    return;
  }
  const payload = new Uint8Array(length);
  let start = 0;
  for (let row = 0; row < values.length; row++) {
    const value = values[row];
    if (value === null) {
      continue;
    }
    if (!(value instanceof Uint8Array)) {
      return;
    }
    payload.set(value, start);
    start += value.byteLength;
  }
  return {
    packed: {
      payload,
      offsets,
      asBuffer: asBuffer ?? false,
      ...(nulls && { nulls }),
    },
    bytes,
  };
}

export function ownBinaryValues({
  payload,
  offsets,
  nulls,
  asBuffer,
}: PackedBinaryValues): (Uint8Array | null)[] {
  // Callers receive views over fresh storage, including when they access a
  // value's backing buffer.
  const buffer = payload.slice().buffer;
  const values = new Array<Uint8Array | null>(offsets.length - 1);
  for (let row = 0; row < values.length; row++) {
    const start = requiredValue(
      offsets[row],
      "ownBinaryValues offsets boundary",
    );
    const end = requiredValue(
      offsets[row + 1],
      "ownBinaryValues offsets boundary",
    );
    const length = end - start;
    values[row] = (() => {
      if (nulls?.[row]) {
        return null;
      }
      if (asBuffer) {
        return Buffer.from(buffer, start, length);
      }
      return new Uint8Array(buffer, start, length);
    })();
  }
  return values;
}
