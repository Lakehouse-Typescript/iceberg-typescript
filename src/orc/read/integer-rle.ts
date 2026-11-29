import { IcebergError } from '../../errors.js';
import { Bytes, zigzag } from '../wire.js';
import {
  packedWidth,
  packedWidthAtLeast,
  unpack,
  unpackSmall,
} from './packed-integers.js';

export function readV1(
  source: Bytes,
  control: number,
  signed: boolean,
): bigint[] {
  const read = (): bigint =>
    signed ? zigzag(source.varint()) : source.varint();
  if (control >= 128) {
    return Array.from({ length: 256 - control }, read);
  }
  const delta = BigInt((source.byte() << 24) >> 24);
  const first = read();
  return Array.from(
    { length: control + 3 },
    (_, i) => first + BigInt(i) * delta,
  );
}

function v1Number(source: Bytes, signed: boolean): number | bigint {
  const raw = source.smallVarint();
  if (!signed) {
    return raw;
  }
  if (typeof raw === 'bigint') {
    return zigzag(raw);
  }
  return raw % 2 === 0 ? raw / 2 : -(raw + 1) / 2;
}

function readNumberRunsV1<Output extends number[] | Int32Array>(
  input: Buffer,
  result: Output,
  signed: boolean,
  seek?: number,
): Output {
  const source = new Bytes(input);
  const count = result.length;
  const exactInt32 = result instanceof Int32Array;
  let position = 0;
  let discard = seek ?? 0;
  while (position < count) {
    const control = source.byte();
    const literal = control >= 128;
    const length = literal ? 256 - control : control + 3;
    const remaining = count - position;
    if (seek === undefined && length > remaining) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'ORC integer run exceeds expected values',
      );
    }
    const skip = Math.min(discard, length);
    const take = Math.min(length - skip, remaining);
    if (literal) {
      for (let i = 0; i < skip; i++) {
        source.smallVarint();
      }
      for (let i = 0; i < take; i++) {
        const value = Number(v1Number(source, signed));
        if (exactInt32 && (value | 0) !== value) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Expected signed 32-bit integer for int',
          );
        }
        result[position + i] = value;
      }
      for (let i = skip + take; i < length; i++) {
        source.smallVarint();
      }
    } else {
      const delta = (source.byte() << 24) >> 24;
      const first = v1Number(source, signed);
      if (typeof first === 'number') {
        const start = first + skip * delta;
        const last = start + (take - 1) * delta;
        if (
          exactInt32 &&
          take &&
          ((start | 0) !== start || (last | 0) !== last)
        ) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Expected signed 32-bit integer for int',
          );
        }
        for (let i = 0, value = start; i < take; i++, value += delta) {
          result[position + i] = value;
        }
      } else {
        appendFixedDeltas(
          result,
          position,
          take,
          first + BigInt(skip * delta),
          BigInt(delta),
          exactInt32,
        );
      }
    }
    position += take;
    discard -= skip;
  }
  if (seek === undefined && source.remaining) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected bytes after ORC integer stream',
    );
  }
  return result;
}

function readPatched(source: Bytes, width: number, count: number): bigint[] {
  const third = source.byte();
  const fourth = source.byte();
  const baseWidth = (third >>> 5) + 1;
  const patchWidth = packedWidth(third & 31);
  const gapWidth = (fourth >>> 5) + 1;
  const patches = fourth & 31;
  const combinedWidth = packedWidthAtLeast(patchWidth + gapWidth);
  if (!combinedWidth || !patches) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC integer patch widths');
  }
  const rawBase = source.bigEndian(baseWidth);
  const sign = 1n << BigInt(baseWidth * 8 - 1);
  const base = rawBase & sign ? -(rawBase & (sign - 1n)) : rawBase;
  const values = unpack(source, width, count);
  const mask = (1n << BigInt(patchWidth)) - 1n;
  let at = 0;
  let gap = 0;
  let previous = -1;
  for (const raw of unpack(source, combinedWidth, patches)) {
    const skip = Number(raw >> BigInt(patchWidth));
    const patch = raw & mask;
    if (skip >= 2 ** gapWidth) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid ORC integer patch gap');
    }
    gap += skip;
    if (skip === 255 && patch === 0n) {
      continue;
    }
    at += gap;
    const value = values[at];
    if (at <= previous || at >= count || !patch || value === undefined) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid ORC integer patch location',
      );
    }
    values[at] = value | (patch << BigInt(width));
    previous = at;
    gap = 0;
  }
  if (gap !== 0) {
    throw new IcebergError('CORRUPT_DATA', 'Incomplete ORC integer patch');
  }
  return values.map((value) => base + value);
}

const unchangedNumber = (value: number): number => value;

export function readV2(
  source: Bytes,
  control: number,
  signed: boolean,
  numbers: true,
): number[];
export function readV2(
  source: Bytes,
  control: number,
  signed: boolean,
  numbers?: false,
): bigint[];
export function readV2(
  source: Bytes,
  control: number,
  signed: boolean,
  numbers = false,
): (number | bigint)[] {
  const output = (values: bigint[]): (number | bigint)[] =>
    numbers ? values.map(Number) : values;
  const mode = control >>> 6;
  if (mode === 0) {
    const raw = source.bigEndian(((control >>> 3) & 7) + 1);
    const value = signed ? zigzag(raw) : raw;
    return Array<number | bigint>((control & 7) + 3).fill(
      numbers ? Number(value) : value,
    );
  }
  const code = (control >>> 1) & 31;
  const width = packedWidth(code);
  const count = (((control & 1) << 8) | source.byte()) + 1;
  if (mode === 1) {
    if (width <= 32) {
      return numbers
        ? unpackSmall(source, width, count, signed, unchangedNumber)
        : unpackSmall(source, width, count, signed, BigInt);
    }
    const values = unpack(source, width, count);
    return output(signed ? values.map(zigzag) : values);
  }
  if (mode === 2) {
    return output(readPatched(source, width, count));
  }
  const base = source.varint();
  const first = signed ? zigzag(base) : base;
  const delta = zigzag(source.varint());
  if (code === 0) {
    const values: bigint[] = new Array(count);
    let value = first;
    for (let i = 0; i < count; i++, value += delta) {
      values[i] = value;
    }
    return output(values);
  }
  if (count < 2) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC integer delta run');
  }
  if (numbers && width <= 32) {
    const start = Number(first);
    const step = Number(delta);
    // Use numbers only when every possible value in the run is exact.
    const bound =
      Math.abs(start) + Math.abs(step) + (count - 2) * (2 ** width - 1);
    if (Number.isSafeInteger(bound)) {
      const values = new Array<number>(count);
      values[0] = start;
      values[1] = start + step;
      const bytes = source.take(Math.ceil(((count - 2) * width) / 8));
      appendPackedNumbers(values, 2, count - 2, bytes, width, 0, false);
      const direction = step < 0 ? -1 : 1;
      let previous = start + step;
      for (let i = 2; i < count; i++) {
        const difference = values[i];
        if (difference === undefined) {
          throw new IcebergError('CORRUPT_DATA', 'Missing ORC integer delta');
        }
        previous += direction * difference;
        values[i] = previous;
      }
      return values;
    }
  }
  let previous = first + delta;
  const values = [first, previous];
  const reverse = delta < 0n;
  for (const difference of unpack(source, width, count - 2)) {
    previous += reverse ? -difference : difference;
    values.push(previous);
  }
  return output(values);
}

export function integerRle(
  input: Buffer,
  count: number,
  signed: boolean,
  version2: boolean,
  seek?: number,
): bigint[] {
  return readIntegerRuns(
    input,
    count,
    version2
      ? (source, control) => readV2(source, control, signed)
      : (source, control) => readV1(source, control, signed),
    seek,
  );
}

export function integerRleNumbers(
  input: Buffer,
  count: number,
  signed: boolean,
  version2: boolean,
  seek?: number,
): number[] {
  return version2
    ? readNumberRunsV2(input, new Array<number>(count), signed, seek)
    : readNumberRunsV1(input, new Array<number>(count), signed, seek);
}

export function integerRleInt32(
  input: Buffer,
  count: number,
  version2 = true,
): Int32Array {
  return version2
    ? readNumberRunsV2(input, new Int32Array(count), true)
    : readNumberRunsV1(input, new Int32Array(count), true);
}

function readNumberRunsV2<Output extends number[] | Int32Array>(
  input: Buffer,
  result: Output,
  signed: boolean,
  seek?: number,
): Output {
  const source = new Bytes(input);
  const count = result.length;
  const exactInt32 = result instanceof Int32Array;
  let position = 0;
  let discard = seek ?? 0;
  while (position < count) {
    const control = source.byte();
    const mode = control >>> 6;
    const code = (control >>> 1) & 31;
    // Write common packed integers and fixed deltas straight into the output.
    const width = packedWidth(code);
    const direct = mode === 1 && width <= 32;
    const fixed = mode === 3 && code === 0;
    const run =
      direct || fixed ? undefined : readV2(source, control, signed, true);
    const length = run?.length ?? (((control & 1) << 8) | source.byte()) + 1;
    const remaining = count - position;
    if (seek === undefined && length > remaining) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'ORC integer run exceeds expected values',
      );
    }
    const skip = Math.min(discard, length);
    const take = Math.min(length - skip, remaining);
    if (run) {
      for (let i = 0; i < take; i++) {
        const value = run[skip + i];
        if (value === undefined) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Missing ORC integer run value',
          );
        }
        if (exactInt32 && (value | 0) !== value) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Expected signed 32-bit integer for int',
          );
        }
        result[position + i] = value;
      }
    } else if (direct && width === 16) {
      const bytes = source.take(length * 2);
      for (let i = 0, byte = skip * 2; i < take; i++, byte += 2) {
        const value = bytes.readUInt16BE(byte);
        result[position + i] = signed ? (value >>> 1) ^ -(value & 1) : value;
      }
    } else if (direct) {
      const bytes = source.take(Math.ceil((length * width) / 8));
      appendPackedNumbers(result, position, take, bytes, width, skip, signed);
    } else {
      const base = source.varint();
      const delta = zigzag(source.varint());
      const first = (signed ? zigzag(base) : base) + BigInt(skip) * delta;
      appendFixedDeltas(result, position, take, first, delta, exactInt32);
    }
    position += take;
    discard -= skip;
  }
  if (seek === undefined && source.remaining) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected bytes after ORC integer stream',
    );
  }
  return result;
}

function appendPackedNumbers(
  result: number[] | Int32Array,
  start: number,
  count: number,
  bytes: Buffer,
  width: number,
  skip: number,
  signed: boolean,
): void {
  if (count === 0) {
    return;
  }
  const bitOffset = skip * width;
  let cursor = bitOffset >>> 3;
  let bits = 0;
  let value = 0;
  if (bitOffset & 7) {
    bits = 8 - (bitOffset & 7);
    value = bytes.readUInt8(cursor++) & ((1 << bits) - 1);
  }
  for (let i = 0; i < count; i++) {
    while (bits < width) {
      value = value * 256 + bytes.readUInt8(cursor++);
      bits += 8;
    }
    bits -= width;
    const divisor = 1 << bits;
    const raw = Math.floor(value / divisor);
    value -= raw * divisor;
    result[start + i] = signed ? (raw >>> 1) ^ -(raw & 1) : raw;
  }
}

function appendFixedDeltas(
  result: number[] | Int32Array,
  position: number,
  count: number,
  first: bigint,
  delta: bigint,
  exactInt32: boolean,
): void {
  const start = Number(first);
  const step = Number(delta);
  const last = Number(first + BigInt(count - 1) * delta);
  if (exactInt32 && count && ((start | 0) !== start || (last | 0) !== last)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Expected signed 32-bit integer for int',
    );
  }
  // Every value in the monotonic run is exact when its endpoints and step are
  // safe integers.
  if (
    Number.isSafeInteger(start) &&
    Number.isSafeInteger(step) &&
    Number.isSafeInteger(last)
  ) {
    let value = start;
    for (let i = 0; i < count; i++, value += step) {
      result[position + i] = value;
    }
  } else {
    let value = first;
    for (let i = 0; i < count; i++, value += delta) {
      result[position + i] = Number(value);
    }
  }
}

function readIntegerRuns<T>(
  input: Buffer,
  count: number,
  read: (source: Bytes, control: number) => T[],
  seek?: number,
): T[] {
  const source = new Bytes(input);
  const result: T[] = [];
  let discard = seek ?? 0;
  while (result.length < count) {
    const run = read(source, source.byte());
    const remaining = count - result.length;
    if (seek === undefined && run.length > remaining) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'ORC integer run exceeds expected values',
      );
    }
    const skip = Math.min(discard, run.length);
    result.push(
      ...(skip || run.length > remaining
        ? run.slice(skip, skip + remaining)
        : run),
    );
    discard -= skip;
  }
  if (seek === undefined && source.remaining) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected bytes after ORC integer stream',
    );
  }
  return result;
}
