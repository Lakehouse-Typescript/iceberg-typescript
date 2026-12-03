import { bloomInteger } from '../../values/conversion.js';
import { bloomEpochDay } from '../../values/temporal.js';
import { decimalParts, fixedSize } from '../../metadata/schema/schema.js';
import type { Primitive } from '../../metadata/index.js';
import { Calendar, OrcKind, Stream, type OrcType } from '../schema.js';
import { Proto } from '../wire.js';
import {
  binary,
  decimalValue,
  floorDivide,
  formatDecimal,
  uuidBytes,
} from '../../values/index.js';
import {
  millisecondsPerDayBigInt,
  nanosecondsPerMicrosecond,
  nanosecondsPerMillisecond,
} from '../../units/time.js';

interface BloomFormat {
  writer: number;
  writerVersion: number;
  calendar: Calendar;
}

type OrcBloomHash = (type: Primitive, value: unknown) => bigint | undefined;

const unsigned = (n: bigint): bigint => BigInt.asUintN(64, n);
const signed = (n: bigint): bigint => BigInt.asIntN(64, n);

function integerHash(value: bigint): bigint {
  let hash = signed(~value + (value << 21n));
  hash ^= hash >> 24n;
  hash = signed(hash * 265n);
  hash ^= hash >> 14n;
  hash = signed(hash * 21n);
  hash ^= hash >> 28n;
  return unsigned(hash + (hash << 31n));
}

function bytesHash(input: Uint8Array): bigint {
  const data = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  const rotate = (n: bigint, width: bigint): bigint =>
    unsigned((n << width) | (n >> (64n - width)));
  const mix = (n: bigint): bigint =>
    unsigned(
      rotate(unsigned(n * 0x87c37b91114253d5n), 31n) * 0x4cf5ad432745937fn,
    );
  let hash = 104729n;
  let position = 0;
  for (; position + 8 <= data.length; position += 8) {
    hash ^= mix(data.readBigUInt64LE(position));
    hash = unsigned(rotate(hash, 27n) * 5n + 0x52dce729n);
  }
  if (position !== data.length) {
    let tail = 0n;
    for (let j = data.length - 1; j >= position; j--) {
      tail = (tail << 8n) | BigInt(data.readUInt8(j));
    }
    hash ^= mix(tail);
  }
  hash ^= BigInt(data.length);
  hash = unsigned((hash ^ (hash >> 33n)) * 0xff51afd7ed558ccdn);
  hash = unsigned((hash ^ (hash >> 33n)) * 0xc4ceb9fe1a85ec53n);
  return hash ^ (hash >> 33n);
}

function dateHash(
  type: Primitive,
  value: unknown,
  calendar: Calendar,
): bigint | undefined {
  const days = bloomEpochDay(type, value);
  if (
    days === undefined ||
    (calendar !== Calendar.ProlepticGregorian && days < -141427n)
  ) {
    return;
  }
  return integerHash(days);
}

function floatingBloomHasher(
  orc: OrcType,
  field: Primitive,
  format: BloomFormat,
): OrcBloomHash | undefined {
  // Older non-Java writers may index the value before rounding it to
  // float32.
  if (orc.kind === OrcKind.Float && format.writer !== 0) {
    return;
  }
  if (
    field !== 'double' &&
    (field !== 'float' || orc.kind !== OrcKind.Float)
  ) {
    return;
  }
  return (_, value) => {
    if (typeof value !== 'number' || Number.isNaN(value)) {
      return;
    }
    const bits = Buffer.allocUnsafe(8);
    bits.writeDoubleLE(value);
    return integerHash(bits.readBigInt64LE());
  };
}

function binaryBloomHasher(field: Primitive): OrcBloomHash | undefined {
  if (field === 'uuid') {
    return (_, value) => bytesHash(uuidBytes(value));
  }
  if (field === 'binary' || fixedSize(field)) {
    return (_, value) => bytesHash(binary(value));
  }
  return;
}

function timestampBloomHasher(
  orc: OrcType,
  field: Primitive,
  utf8: boolean,
  version: number,
  format: BloomFormat,
  zone: string | undefined,
): OrcBloomHash | undefined {
  if (
    format.writer !== 0 ||
    format.writerVersion < 6 ||
    !utf8 ||
    version !== 1
  ) {
    return;
  }
  if (
    orc.kind === OrcKind.Timestamp &&
    !['UTC', 'Etc/UTC', 'GMT', 'Etc/GMT', 'Z'].includes(zone ?? '')
  ) {
    return;
  }
  if (
    ![
      'timestamp',
      'timestamp_ns',
      'timestamptz',
      'timestamptz_ns',
    ].includes(field)
  ) {
    return;
  }
  return (type, value) => {
    if (type !== field || typeof value !== 'bigint') {
      return;
    }
    const millis = floorDivide(
      value,
      type.endsWith('_ns')
        ? nanosecondsPerMillisecond
        : nanosecondsPerMicrosecond,
    );
    if (
      format.calendar !== Calendar.ProlepticGregorian &&
      millis < -141427n * millisecondsPerDayBigInt
    ) {
      return;
    }
    return integerHash(millis);
  };
}

function decimalBloomHasher(
  field: Primitive,
  utf8: boolean,
  format: BloomFormat,
): OrcBloomHash | undefined {
  const decimal = decimalParts(field);
  if (!decimal || !utf8 || format.writer !== 0) {
    return;
  }
  return (_, value) => {
    const scale = decimal[1];
    const text = formatDecimal(decimalValue(field, value), scale);
    return bytesHash(
      Buffer.from(
        scale ? text.replace(/0+$/, '').replace(/\.$/, '') : text,
      ),
    );
  };
}

export function orcBloomHasher(
  orc: OrcType,
  field: Primitive,
  kind: Stream,
  encoding: Proto,
  format: BloomFormat,
  zone: string | undefined,
): OrcBloomHash | undefined {
  const utf8 = kind === Stream.BloomFilterUtf8;
  const version = encoding.number(3);
  if (utf8 && version > 1) {
    return;
  }
  switch (orc.kind) {
    case OrcKind.Byte:
    case OrcKind.Short:
    case OrcKind.Int:
    case OrcKind.Long:
      if (field !== 'int' && field !== 'long' && field !== 'time') {
        return;
      }
      return (_, value) => {
        const number = bloomInteger(value);
        return number === undefined ? undefined : integerHash(number);
      };
    case OrcKind.Float:
    case OrcKind.Double:
      return floatingBloomHasher(orc, field, format);
    case OrcKind.String:
    case OrcKind.Char:
    case OrcKind.Varchar:
      // The older writer may use the JVM's default character encoding.
      if (field !== 'string' || !utf8) {
        return;
      }
      return (_, value) =>
        typeof value === 'string' ? bytesHash(Buffer.from(value)) : undefined;
    case OrcKind.Binary:
      return binaryBloomHasher(field);
    case OrcKind.Date:
      if (
        field === 'date' ||
        field === 'timestamp' ||
        field === 'timestamp_ns'
      ) {
        return (type, value) => dateHash(type, value, format.calendar);
      }
      return;
    case OrcKind.Timestamp:
    case OrcKind.TimestampInstant:
      return timestampBloomHasher(orc, field, utf8, version, format, zone);
    case OrcKind.Decimal:
      return decimalBloomHasher(field, utf8, format);

  }
}

export interface OrcBloomFilter {
  mightContain(type: Primitive, value: unknown): boolean;
}

function readFilter(
  entry: Proto,
  kind: Stream,
  hash: OrcBloomHash,
): OrcBloomFilter | undefined {
  const hashes = entry.number(1);
  const bits =
    kind === Stream.BloomFilterUtf8
      ? entry.buffers(3).at(-1)
      : Buffer.concat(entry.fixed64(2));
  if (
    hashes < 1 ||
    hashes > 64 ||
    !bits?.length ||
    bits.length % 8 ||
    bits.length > 0x0fffffff
  ) {
    return;
  }
  return {
    mightContain(type, value) {
      try {
        const code = hash(type, value);
        if (code === undefined) {
          return true;
        }
        const size = bits.length * 8;
        const low = Number(BigInt.asIntN(32, code));
        const high = Number(BigInt.asIntN(32, code >> 32n));
        for (let i = 1; i <= hashes; i++) {
          const combined = (low + Math.imul(i, high)) | 0;
          const position = (combined < 0 ? ~combined : combined) % size;
          if (!(bits.readUInt8(position >>> 3) & (1 << (position & 7)))) {
            return false;
          }
        }
        return true;
      } catch {
        return true;
      }
    },
  };
}

export function orcBloomEntries(
  bytes: Buffer,
  kind: Stream,
  groups: number,
  hash: OrcBloomHash,
): (OrcBloomFilter | undefined)[] {
  const entries = new Proto(bytes).buffers(1);
  if (entries.length !== groups) {
    return [];
  }
  return entries.map((bytes) => {
    try {
      return readFilter(new Proto(bytes), kind, hash);
    } catch {
      return;
    }
  });
}
