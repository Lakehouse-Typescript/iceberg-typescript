import {
  integerRle,
  integerRleInt32,
  integerRleNumbers,
} from './integer-rle.js';
import { IcebergError } from '../../errors.js';
import type { OrcStripeColumns, OrcStreamSeek } from './row-groups.js';
import {
  Stream,
  streamKey,
  Encoding,
  OrcKind,
  julianToGregorian,
} from '../schema.js';
import type { Proto } from '../wire.js';
import {
  bitsRle,
  Bytes,
  byteRle,
  zigzag,
} from '../wire.js';
import { decodeUtf8, floorDivide, formatDecimal } from '../../values/index.js';
import type { OrcTail } from './file-tail.js';
import type { OrcStringDictionary } from './column-cache.js';
import { decodeStream } from './stripe-streams.js';
import { orcFieldColumns, orcTypeAt } from './file-tail.js';
import { orcDictionarySize } from '../read-limits.js';
import { SequentialOrcStreams } from './sequential-streams.js';
import {
  millisecondsPerMinuteBigInt,
  millisecondsPerSecondBigInt,
  millisecondsPerDayBigInt,
  nanosecondsPerDay,
  nanosecondsPerMillisecond,
  nanosecondsPerSecond,
} from '../../units/time.js';

const EMPTY = Buffer.alloc(0);
const BASE_MS = 1_420_070_400_000n;

function timezoneOffset(zone: string | undefined): (millis: bigint) => bigint {
  if (!zone || ['UTC', 'Etc/UTC', 'GMT', 'Etc/GMT', 'Z'].includes(zone)) {
    return () => 0n;
  }
  const fixed = /^GMT([+-])(\d{1,2})(?::?(\d{2}))?$/.exec(zone);
  if (fixed) {
    const offset =
      BigInt(Number(fixed[2]) * 60 + Number(fixed[3] ?? '0')) *
      millisecondsPerMinuteBigInt *
      (fixed[1] === '-' ? -1n : 1n);
    return () => offset;
  }
  let formatter: Intl.DateTimeFormat;
  try {
    formatter = new Intl.DateTimeFormat('en', {
      timeZone: zone,
      timeZoneName: 'longOffset',
    });
  } catch (cause) {
    throw new IcebergError(
      'CORRUPT_DATA', `Invalid ORC writer time zone ${zone}`, { cause },
    );
  }
  return (millis) => {
    const raw = formatter
      .formatToParts(Number(millis))
      .find((part) => part.type === 'timeZoneName')?.value;
    if (raw === 'GMT') {
      return 0n;
    }
    const match = /^GMT([+-])(\d{2}):(\d{2})(?::(\d{2}))?$/.exec(raw ?? '');
    if (!match) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Invalid ORC writer time zone offset ${raw}`,
      );
    }
    return (
      BigInt(
        (Number(match[2]) * 60 + Number(match[3])) * 60 +
          Number(match[4] ?? '0'),
      ) * millisecondsPerSecondBigInt *
        (match[1] === '-' ? -1n : 1n)
    );
  };
}

export class OrcColumnStreams {
  private readonly sequential: SequentialOrcStreams | undefined;

  constructor(
    readonly tail: OrcTail,
    readonly columns: OrcStripeColumns,
    readonly streams: Map<number, Buffer>,
    readonly seeks?: ReadonlyMap<number, OrcStreamSeek>,
    public dictionaries?: Map<number, OrcStringDictionary>,
    readonly columnCacheKey?: string,
    sequential = false,
  ) {
    if (sequential) {
      const streamsByKey = new Map(
        columns.streams.map((item) => [item.key, item]),
      );
      this.sequential = new SequentialOrcStreams((key) => {
        const item = streamsByKey.get(key);
        return item ? this.stream(item.column, item.kind) : EMPTY;
      });
      this.dictionaries ??= new Map();
    }
  }

  finish(): void {
    this.sequential?.finish();
  }

  stream(id: number, kind: Stream): Buffer {
    const key = streamKey(id, kind);
    const input = this.streams.get(key);
    return input
      ? decodeStream(
          this.tail,
          this.columns,
          input,
          id,
          kind,
          this.seeks?.get(key),
        )
      : EMPTY;
  }

  bits(id: number, kind: Stream, count: number): boolean[] {
    const key = streamKey(id, kind);
    if (this.sequential) {
      return this.sequential.bits(key, count);
    }
    const seek = this.seeks?.get(key);
    return bitsRle(this.stream(id, kind), count, seek?.discard, seek?.bits);
  }

  isMasked(id: number | undefined): boolean {
    return (
      id !== undefined && (this.columns.encryption?.masked.has(id) ?? false)
    );
  }

  encoding(id: number): Proto {
    const encoding = this.columns.encodings[id];
    if (!encoding) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Missing ORC encoding for column ${id}`,
      );
    }
    return encoding;
  }

  integer(
    id: number,
    kind: Stream,
    count: number,
    signed?: boolean,
  ): bigint[];
  integer(
    id: number,
    kind: Stream,
    count: number,
    signed: boolean,
    numbers: true,
    dictionary?: boolean,
  ): number[];
  integer(
    id: number,
    kind: Stream,
    count: number,
    signed = false,
    numbers = false,
    dictionary = false,
  ): bigint[] | number[] {
    const encoding = this.encoding(id).number(1);
    if (encoding > Encoding.DictionaryV2) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported ORC column encoding ${encoding}`,
      );
    }
    const key = streamKey(id, kind);
    const v2 = encoding >= Encoding.DirectV2;
    if (this.sequential && !dictionary) {
      return numbers
        ? this.sequential.numbers(key, count, signed, v2)
        : this.sequential.integers(key, count, signed, v2);
    }
    const decode = numbers ? integerRleNumbers : integerRle;
    return decode(
      this.stream(id, kind),
      count,
      signed,
      v2,
      this.seeks?.get(key)?.discard,
    );
  }

  lengths(id: number, count: number, dictionary = false): number[] {
    const lengths = this.integer(
      id, Stream.Length, count, false, true, dictionary,
    );
    for (const value of lengths) {
      if (!Number.isSafeInteger(value) || value < 0) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid ORC value length');
      }
    }
    return lengths;
  }

  bytes(id: number, count: number, kind = Stream.Data): Buffer[] {
    const dictionary = kind === Stream.DictionaryData;
    const lengths = this.lengths(id, count, dictionary);
    if (this.sequential && !dictionary) {
      const payload = this.sequential.raw(streamKey(id, kind));
      return lengths.map((length) => payload.take(length));
    }
    const payload = new Bytes(this.stream(id, kind));
    const values = lengths.map((length) => payload.take(length));
    if (payload.remaining && !this.seeks?.has(streamKey(id, kind))) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Unexpected trailing ORC string or binary data',
      );
    }
    return values;
  }

  strings(id: number, count: number): string[] {
    const encoding = this.encoding(id);
    const mode = encoding.number(1);
    if (mode !== Encoding.Dictionary && mode !== Encoding.DictionaryV2) {
      return this.bytes(id, count).map(decodeUtf8);
    }
    let dictionary = this.dictionaries?.get(id);
    if (!dictionary) {
      const items = orcDictionarySize(encoding.uint(2), this.tail.readLimits);
      dictionary = {
        bytes: this.bytes(id, items, Stream.DictionaryData),
        values: new Array<string | undefined>(items).fill(undefined),
      };
      if (this.columnCacheKey !== undefined) {
        this.dictionaries ??= new Map();
      }
      this.dictionaries?.set(id, dictionary);
    }
    const { bytes, values } = dictionary;
    return this.integer(id, Stream.Data, count, false, true).map((index) => {
      const item = bytes[index];
      if (item === undefined) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid ORC dictionary index');
      }
      return (values[index] ??= decodeUtf8(item));
    });
  }

  exactIntColumn(id: number, count: number): Int32Array | undefined {
    const { kind } = orcTypeAt(this.tail.types, id);
    if (
      !count ||
      this.sequential ||
      this.seeks ||
      (kind !== OrcKind.Int && kind !== OrcKind.Short) ||
      this.streams.has(streamKey(id, Stream.Present))
    ) {
      return;
    }
    const encoding = this.encoding(id).number(1);
    if (encoding <= Encoding.DictionaryV2) {
      return integerRleInt32(
        this.stream(id, Stream.Data),
        count,
        encoding >= Encoding.DirectV2,
      );
    }
  }

  structColumns(id: number): Map<number, number> {
    const source = orcTypeAt(this.tail.types, id);
    if (source.kind !== OrcKind.Struct) {
      throw new IcebergError('CORRUPT_DATA', 'Expected an ORC struct');
    }
    return orcFieldColumns(this.tail.types, source);
  }

  private floatingPoint(
    id: number,
    kind: OrcKind.Float | OrcKind.Double,
    count: number,
  ): number[] {
    const width = kind === OrcKind.Float ? 4 : 8;
    const key = streamKey(id, Stream.Data);
    const data = this.sequential?.raw(key).take(count * width) ??
      this.stream(id, Stream.Data);
    if (
      data.length < count * width ||
      (data.length !== count * width &&
        !this.seeks?.has(streamKey(id, Stream.Data)))
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid ORC floating-point stream length',
      );
    }
    return Array.from({ length: count }, (_, index) =>
      width === 4
        ? data.readFloatLE(index * width)
        : data.readDoubleLE(index * width),
    );
  }

  private decimals(id: number, count: number): string[] {
    const scales = this.integer(id, Stream.Secondary, count, true);
    const key = streamKey(id, Stream.Data);
    const data =
      this.sequential?.raw(key) ?? new Bytes(this.stream(id, Stream.Data));
    const decimals = scales.map((scale) => {
      if (scale < -38n || scale > 38n) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid ORC decimal scale');
      }
      const unscaled = zigzag(data.varint(128));
      return scale < 0n
        ? String(unscaled * 10n ** -scale)
        : formatDecimal(unscaled, Number(scale));
    });
    if (data.remaining && !this.sequential && !this.seeks?.has(key)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Unexpected data after ORC decimals',
      );
    }
    return decimals;
  }

  primitive(
    id: number,
    kind: OrcKind.Byte | OrcKind.Short | OrcKind.Int | OrcKind.Date,
    count: number,
  ): number[];
  primitive(
    id: number,
    kind: OrcKind.Timestamp | OrcKind.TimestampInstant,
    count: number,
  ): bigint[];
  primitive(id: number, kind: OrcKind, count: number): unknown[];
  primitive(id: number, kind: OrcKind, count: number): unknown[] {
    switch (kind) {
      case OrcKind.Boolean:
        return this.bits(id, Stream.Data, count);
      case OrcKind.Byte: {
        const key = streamKey(id, Stream.Data);
        const seek = this.seeks?.get(key);
        return Array.from(
          this.sequential?.bytes(key, count) ??
            byteRle(this.stream(id, Stream.Data), count, seek?.discard),
          (value) => (value << 24) >> 24,
        );
      }
      case OrcKind.Short:
      case OrcKind.Int:
        return this.integer(id, Stream.Data, count, true, true);
      case OrcKind.Long:
        return this.integer(id, Stream.Data, count, true);
      case OrcKind.Date:
        return this.integer(id, Stream.Data, count, true, true).map((day) =>
          julianToGregorian(day, this.tail.calendar),
        );
      case OrcKind.Float:
      case OrcKind.Double:
        return this.floatingPoint(id, kind, count);
      case OrcKind.String:
      case OrcKind.Char:
      case OrcKind.Varchar:
        return this.strings(id, count);
      case OrcKind.Binary:
      case OrcKind.Geometry:
      case OrcKind.Geography:
        return this.bytes(id, count);
      case OrcKind.Timestamp:
      case OrcKind.TimestampInstant: {
        const nanoParts = this.integer(id, Stream.Secondary, count);
        const offset = timezoneOffset(
          kind === OrcKind.Timestamp ? this.columns.zone : undefined,
        );
        const epoch = BASE_MS - offset(BASE_MS);
        return this.integer(id, Stream.Data, count, true).map((seconds, i) => {
          const code = nanoParts[i];
          if (code === undefined) {
            throw new IcebergError(
              'CORRUPT_DATA',
              'Missing ORC timestamp nanos',
            );
          }
          const trailing = code & 7n;
          const nanos = (code >> 3n) * (trailing ? 10n ** (trailing + 1n) : 1n);
          if (nanos >= nanosecondsPerSecond) {
            throw new IcebergError(
              'CORRUPT_DATA',
              'Invalid ORC timestamp nanos',
            );
          }
          let millis = seconds * millisecondsPerSecondBigInt + epoch +
            nanos / nanosecondsPerMillisecond;
          if (millis < 0n && nanos >= nanosecondsPerMillisecond) {
            millis -= millisecondsPerSecondBigInt;
          }
          millis += offset(millis);
          const day = floorDivide(millis, millisecondsPerDayBigInt);
          const corrected = julianToGregorian(Number(day), this.tail.calendar);
          return (
            floorDivide(millis, millisecondsPerSecondBigInt) *
              nanosecondsPerSecond +
            nanos +
            (BigInt(corrected) - day) * nanosecondsPerDay
          );
        });
      }
      case OrcKind.Decimal:
        return this.decimals(id, count);
      default:
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Unsupported ORC column kind ${kind}`,
        );
    }
  }
}
