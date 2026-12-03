import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import type { DecodedArray, ParquetType } from '../../types.js';
import { ByteWriter } from '../pages/byte-writer.js';
import { checkParquetPageLimit } from '../pages/page-limits.js';

const vectorSize = 1 << 10;
const vectorLogSize = 10;
const positivePowers = [
  1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12,
  1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
];
const negativePowers = [
  1, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10,
  1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18,
];

function scalePower(powers: readonly number[], index: number): number {
  return requiredValue(powers[index], "scalePower powers element");
}

interface AlpVector {
  exponent: number;
  factor: number;
  frame: bigint;
  width: number;
  exceptions: boolean[];
  deltas: bigint[];
  bytes: number;
  exceptionCount: number;
}

function floatBits(view: DataView, value: number, float: boolean): bigint {
  if (float) {
    view.setFloat32(0, value, true);
    return BigInt(view.getUint32(0, true));
  }
  view.setFloat64(0, value, true);
  return view.getBigUint64(0, true);
}

function scaledValue(
  value: number,
  exponent: number,
  factor: number,
  float: boolean,
): number {
  if (!float) {
    return value * scalePower(positivePowers, exponent) *
      scalePower(negativePowers, factor);
  }
  return Math.fround(
    Math.fround(
      Math.fround(value) * Math.fround(scalePower(positivePowers, exponent)),
    ) * Math.fround(scalePower(negativePowers, factor)),
  );
}

function decodedValue(
  integer: bigint,
  exponent: number,
  factor: number,
  float: boolean,
): number {
  if (!float) {
    return Number(integer) * scalePower(positivePowers, factor) *
      scalePower(negativePowers, exponent);
  }
  return Math.fround(
    Math.fround(
      Math.fround(Number(integer)) *
        Math.fround(scalePower(positivePowers, factor)),
    ) * Math.fround(scalePower(negativePowers, exponent)),
  );
}

function integerValue(
  value: number,
  exponent: number,
  factor: number,
  float: boolean,
): bigint | undefined {
  if (!Number.isFinite(value)) {
    return;
  }
  const rounded = Math.round(scaledValue(value, exponent, factor, float));
  if (!Number.isFinite(rounded) || !Number.isInteger(rounded)) {
    return;
  }
  if (float) {
    if (rounded < -2_147_483_648 || rounded > 2_147_483_647) {
      return;
    }
  } else if (rounded < -(2 ** 63) || rounded >= 2 ** 63) {
    return;
  }
  return BigInt(rounded);
}

function encodeCandidate(
  values: number[],
  originals: bigint[],
  bitView: DataView,
  float: boolean,
  exponent: number,
  factor: number,
): AlpVector {
  const stride = float ? 4 : 8;
  const integers = new Array<bigint>(values.length);
  const exceptions = new Array<boolean>(values.length);
  let placeholder: bigint | undefined;
  let exceptionCount = 0;
  for (let index = 0; index < values.length; index++) {
    const value = requiredValue(
      values[index],
      "encodeCandidate values element",
    );
    const integer = integerValue(value, exponent, factor, float);
    const exact = integer !== undefined && floatBits(
      bitView,
      decodedValue(integer, exponent, factor, float),
      float,
    ) === requiredValue(originals[index], "encodeCandidate originals element");
    if (exact) {
      integers[index] = integer;
      exceptions[index] = false;
      placeholder ??= integer;
    } else {
      exceptions[index] = true;
      exceptionCount++;
    }
  }
  placeholder ??= 0n;
  for (let index = 0; index < values.length; index++) {
    if (exceptions[index]) {
      integers[index] = placeholder;
    }
  }

  let frame = requiredValue(integers[0], "encodeCandidate integers element");
  for (const integer of integers) {
    if (integer < frame) {
      frame = integer;
    }
  }
  const deltas = integers.map((integer) => integer - frame);
  let maximum = 0n;
  for (const delta of deltas) {
    if (delta > maximum) {
      maximum = delta;
    }
  }
  const width = maximum ? maximum.toString(2).length : 0;
  const bytes = (float ? 9 : 13) +
    Math.ceil(values.length * width / 8) + exceptionCount * (stride + 2);
  return {
    exponent, factor, frame, width, exceptions, deltas, bytes, exceptionCount,
  };
}

function betterCandidate(candidate: AlpVector, best: AlpVector | undefined) {
  return !best || candidate.bytes < best.bytes ||
    (candidate.bytes === best.bytes &&
      candidate.exceptionCount < best.exceptionCount);
}

function vectorPresets(
  values: number[],
  originals: bigint[],
  float: boolean,
  bitView: DataView,
): AlpVector[] {
  const maxExponent = float ? 10 : 18;
  const sampleSize = Math.min(256, values.length);
  const step = values.length / sampleSize;
  const sampleIndexes = Array.from(
    { length: sampleSize },
    (_, index) => Math.floor(index * step),
  );
  const sample = sampleIndexes.map((index) => requiredValue(
    values[index],
    "vectorPresets values element",
  ));
  const sampleOriginals = sampleIndexes.map((index) => requiredValue(
    originals[index],
    "vectorPresets originals element",
  ));
  const presets: AlpVector[] = [];

  for (let exponent = 0; exponent <= maxExponent; exponent++) {
    for (let factor = 0; factor <= exponent; factor++) {
      const candidate = encodeCandidate(
        sample, sampleOriginals, bitView, float, exponent, factor,
      );
      let index = 0;
      while (
        index < presets.length &&
        !betterCandidate(candidate, presets[index])
      ) {
        index++;
      }
      if (index < 5) {
        presets.splice(index, 0, candidate);
        if (presets.length > 5) {
          presets.pop();
        }
      }
    }
  }
  return presets;
}

function chooseVector(
  values: number[],
  originals: bigint[],
  float: boolean,
): AlpVector {
  const bitView = new DataView(new ArrayBuffer(8));
  let best: AlpVector | undefined;

  for (const preset of vectorPresets(values, originals, float, bitView)) {
    const candidate = encodeCandidate(
      values, originals, bitView, float, preset.exponent, preset.factor,
    );
    if (betterCandidate(candidate, best)) {
      best = candidate;
    }
  }
  return requiredValue(best, "chooseVector best value");
}

function appendUint16(writer: ByteWriter, value: number): void {
  writer.ensure(2);
  writer.view.setUint16(writer.offset, value, true);
  writer.offset += 2;
}

function encodeVector(
  writer: ByteWriter,
  vector: AlpVector,
  originals: bigint[],
  float: boolean,
): void {
  const stride = float ? 4 : 8;
  writer.appendUint8(vector.exponent);
  writer.appendUint8(vector.factor);
  appendUint16(writer, vector.exceptionCount);
  writer.ensure(stride + 1);
  if (float) {
    writer.view.setInt32(writer.offset, Number(vector.frame), true);
  } else {
    writer.view.setBigInt64(writer.offset, vector.frame, true);
  }
  writer.offset += stride;
  writer.appendUint8(vector.width);

  let word = 0n;
  let bits = 0;
  for (const delta of vector.deltas) {
    word |= delta << BigInt(bits);
    bits += vector.width;
    while (bits >= 8) {
      writer.appendUint8(Number(word & 0xffn));
      word >>= 8n;
      bits -= 8;
    }
  }
  if (bits) {
    writer.appendUint8(Number(word & 0xffn));
  }

  for (let index = 0; index < vector.exceptions.length; index++) {
    if (vector.exceptions[index]) {
      appendUint16(writer, index);
    }
  }
  for (let index = 0; index < vector.exceptions.length; index++) {
    if (!vector.exceptions[index]) {
      continue;
    }
    writer.ensure(stride);
    if (float) {
      writer.view.setUint32(
        writer.offset,
        Number(requiredValue(
          originals[index],
          "encodeVector originals element",
        )),
        true,
      );
    } else {
      writer.view.setBigUint64(writer.offset, requiredValue(
        originals[index],
        "encodeVector originals element",
      ), true);
    }
    writer.offset += stride;
  }
}

export function encodeParquetAlp(
  input: DecodedArray,
  type: ParquetType,
  maxDecodedPageBytes: number,
  columnName: string,
): Uint8Array {
  const float = type === 'FLOAT';
  if (!float && type !== 'DOUBLE') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Parquet ALP requires FLOAT or DOUBLE, not ${type}`,
    );
  }
  const values = new Array<number>(input.length);
  for (let index = 0; index < input.length; index++) {
    const value = input[index];
    if (typeof value !== 'number') {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Expected a floating-point value in Parquet ALP page',
      );
    }
    values[index] = float ? Math.fround(value) : value;
  }
  if (!values.length) {
    return new Uint8Array();
  }
  if (values.length > 0x7fff_ffff) {
    throw new IcebergError('DATA_SIZE_LIMIT', 'Parquet ALP page is too large');
  }

  let rawInputView: DataView | undefined;
  if (float && input instanceof Float32Array) {
    rawInputView = new DataView(
      input.buffer,
      input.byteOffset,
      input.byteLength,
    );
  } else if (!float && input instanceof Float64Array) {
    rawInputView = new DataView(
      input.buffer,
      input.byteOffset,
      input.byteLength,
    );
  }
  const bitView = new DataView(new ArrayBuffer(8));
  const originals = values.map((value, index) => {
    if (rawInputView) {
      if (float) {
        return BigInt(rawInputView.getUint32(index * 4, true));
      }
      return rawInputView.getBigUint64(index * 8, true);
    }
    return floatBits(bitView, value, float);
  });

  const vectors: { encoding: AlpVector; originals: bigint[] }[] = [];
  let encodedSize = 7 + 4 * Math.ceil(values.length / vectorSize);
  for (let start = 0; start < values.length; start += vectorSize) {
    const vectorValues = values.slice(start, start + vectorSize);
    const vectorOriginals = originals.slice(start, start + vectorSize);
    const encoding = chooseVector(vectorValues, vectorOriginals, float);
    vectors.push({ encoding, originals: vectorOriginals });
    encodedSize += encoding.bytes;
  }
  checkParquetPageLimit(
    encodedSize, maxDecodedPageBytes, 'decoded bytes', columnName,
  );

  const writer = new ByteWriter(encodedSize);
  writer.appendUint8(0);
  writer.appendUint8(0);
  writer.appendUint8(vectorLogSize);
  writer.appendUint32(values.length);
  let offset = vectors.length * 4;
  for (const { encoding } of vectors) {
    writer.appendUint32(offset);
    offset += encoding.bytes;
  }
  for (const { encoding, originals: vectorOriginals } of vectors) {
    encodeVector(writer, encoding, vectorOriginals, float);
  }
  return writer.getBytes();
}
