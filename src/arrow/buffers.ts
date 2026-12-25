import { Vector, type DataType } from 'arrow-typescript';

// The scan owns these buffers. Preserve the exact view, including byte offsets.
export function bytes(view: ArrayBufferView): Uint8Array {
  return new Uint8Array(view.buffer, view.byteOffset, view.byteLength);
}

interface Shape {
  length: number;
  nullCount: number;
  nullBitmap?: Uint8Array | undefined;
}

export function column<T extends DataType>(
  type: T,
  { length, nullCount, nullBitmap }: Shape,
  data: ArrayBufferView | undefined,
  children: readonly Vector[] = [],
): Vector<T> {
  const validity = nullBitmap ?? new Uint8Array(0);
  return new Vector(type, {
    length, nullCount, children,
    buffers: data ? [validity, bytes(data)] : [validity],
  });
}
