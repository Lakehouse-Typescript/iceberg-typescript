import { requiredValue } from '../required-value.js';
import { arrowIcebergType } from './metadata.js';
import { Vector, type Field } from 'arrow-typescript';
import { bytes, column } from './buffers.js';
import { IcebergError } from '../errors.js';
import { type validity, writeOffset } from '../rows/packed-utf8.js';
import { binary, decimalValue, uuidBytes } from '../values/index.js';

export function arrowBinaryData(
  field: Field,
  values: readonly unknown[],
  shape: ReturnType<typeof validity>,
): Vector | undefined {
  const { type } = field;
  const icebergType = field.metadata[arrowIcebergType];
  if (typeof type === 'object' && type.kind === 'decimal') {
    const data = new Uint32Array(values.length * 4);
    values.forEach((value, i) => {
      if (value == null) {
        return;
      }
      const unscaled = BigInt.asUintN(
        128, decimalValue(requiredValue(
          icebergType,
          'Iceberg decimal type metadata for field ' + field.name,
        ), value),
      );
      for (let word = 0; word < 4; word++) {
        data[i * 4 + word] = Number(
          (unscaled >> BigInt(word * 32)) & 0xffffffffn,
        );
      }
    });
    return column(type, shape, data);
  }
  if (typeof type === 'object' && type.kind === 'fixedSizeBinary') {
    const data = new Uint8Array(values.length * type.byteWidth);
    values.forEach((value, i) => {
      if (value == null) {
        return;
      }
      const bytes = icebergType === 'uuid' ? uuidBytes(value) : binary(value);
      if (bytes.length !== type.byteWidth) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Invalid byte width for Arrow field ${field.name}`,
        );
      }
      data.set(bytes, i * type.byteWidth);
    });
    return column(type, shape, data);
  }
  if (type === 'binary') {
    const parts = values.map((value) =>
      value == null ? undefined : binary(value),
    );
    const valueOffsets = new Int32Array(values.length + 1);
    let size = 0;
    parts.forEach((part, i) => {
      size += part?.byteLength ?? 0;
      writeOffset(valueOffsets, i + 1, size);
    });
    const data = new Uint8Array(size);
    let offset = 0;
    for (const part of parts) {
      if (!part) {
        continue;
      }
      data.set(part, offset);
      offset += part.byteLength;
    }
    return new Vector(type, {
      length: shape.length, nullCount: shape.nullCount, children: [],
      buffers: [
        shape.nullBitmap ?? new Uint8Array(), bytes(valueOffsets), data,
      ],
    });
  }
}
