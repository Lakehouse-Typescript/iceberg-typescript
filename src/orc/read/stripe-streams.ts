import type { StripeKeys } from './encryption.js';
import type {
  OrcStripeColumns,
  OrcStream,
  OrcStreamSeek,
} from './row-groups.js';
import { Proto, readOrcStream } from '../wire.js';
import { checkOrcStreamLength } from '../read-limits.js';
import { IcebergError } from '../../errors.js';
import { streamDescriptor, Stream, streamKey } from '../schema.js';
import { decryptOrcStream } from './encryption.js';
import type { OrcTail, StripeInfo } from './file-tail.js';

function encryptedStreamRegions(
  tail: OrcTail,
  variants: readonly Proto[],
  encodings: Proto[],
  encryption: StripeKeys | undefined,
) {
  const regions = new Map<
    number,
    (ReturnType<typeof streamDescriptor> & { variant: number })[]
  >([
    [Stream.EncryptedIndex, []],
    [Stream.EncryptedData, []],
  ]);
  for (const [variant, message] of variants.entries()) {
    const layout = tail.encryption?.variants[variant];
    if (!layout) {
      throw new IcebergError('CORRUPT_DATA', 'Missing ORC encryption variant');
    }
    const { root, last } = layout;
    const variantEncodings = message.messages(2);
    if (variantEncodings.length !== last - root + 1) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid ORC encrypted column encodings',
      );
    }
    for (const [index, encoding] of variantEncodings.entries()) {
      const column = root + index;
      if (encryption?.columns.get(column) === variant) {
        encodings[column] = encoding;
      }
    }
    for (const stream of message.messages(1).map(streamDescriptor)) {
      const { column, kind } = stream;
      if (
        column < root ||
        column > last ||
        kind === Stream.EncryptedIndex ||
        kind === Stream.EncryptedData ||
        kind === Stream.StripeStatistics ||
        kind === Stream.FileStatistics
      ) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid ORC encrypted stripe stream',
        );
      }
      const index =
        kind === Stream.DictionaryCount ||
        (kind >= Stream.RowIndex && kind <= Stream.BloomFilterUtf8);
      const region = regions.get(
        index ? Stream.EncryptedIndex : Stream.EncryptedData,
      );
      if (!region) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Missing ORC encrypted stripe stream region',
        );
      }
      region.push({ ...stream, variant });
    }
  }
  return regions;
}

export function stripeColumns(
  tail: OrcTail,
  stripe: StripeInfo,
  bytes: Buffer,
  encryption?: StripeKeys,
): OrcStripeColumns {
  const footerStart = stripe.offset + stripe.streamLength;
  const footer = new Proto(readOrcStream(bytes, tail));
  const encodings = footer.messages(2);
  if (encodings.length !== tail.types.length) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC column encodings');
  }
  const variants = footer.messages(4);
  if (variants.length !== (tail.encryption?.variants.length ?? 0)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid ORC stripe encryption variants',
    );
  }
  const regions = encryptedStreamRegions(tail, variants, encodings, encryption);
  let location = stripe.offset;
  const keys = new Set<number>();
  const streams: OrcStream[] = [];
  const indexes = new Map<number, OrcStream>();
  const blooms = new Map<number, OrcStream[]>();
  const add = (
    { column, kind, length }: ReturnType<typeof streamDescriptor>,
    variant?: number,
  ): void => {
    const next = location + length;
    if (column >= tail.types.length || next > footerStart) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid ORC stripe stream');
    }
    if (
      kind <= Stream.BloomFilterUtf8 &&
      kind !== Stream.DictionaryCount &&
      encryption?.columns.get(column) === variant
    ) {
      const key = streamKey(column, kind);
      if (keys.has(key)) {
        throw new IcebergError('CORRUPT_DATA', 'Duplicate ORC stripe stream');
      }
      keys.add(key);
      const stream = { column, kind, key, offset: location, length };
      if (kind === Stream.RowIndex) {
        indexes.set(column, stream);
      } else if (
        kind === Stream.BloomFilter ||
        kind === Stream.BloomFilterUtf8
      ) {
        const filters = blooms.get(column) ?? [];
        filters.push(stream);
        blooms.set(column, filters);
      } else {
        streams.push(stream);
      }
    }
    location = next;
  };
  for (const stream of footer.messages(1).map(streamDescriptor)) {
    if (
      stream.kind !== Stream.EncryptedIndex &&
      stream.kind !== Stream.EncryptedData
    ) {
      add(stream);
      continue;
    }
    const region = regions.get(stream.kind);
    if (!variants.length || !region) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Unexpected ORC encrypted stream region',
      );
    }
    const end = location + stream.length;
    for (const part of region) {
      add(part, part.variant);
    }
    if (location !== end) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid ORC encrypted stream region length',
      );
    }
    regions.delete(stream.kind);
  }
  if (
    [...regions.values()].some((region) =>
      region.some((stream) => stream.length),
    )
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Missing ORC encrypted stream region',
    );
  }
  if (location !== footerStart) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'ORC stripe stream sizes do not match its footer',
    );
  }
  return {
    encodings,
    streams,
    indexes,
    blooms,
    zone: footer.text(3),
    encryption,
  };
}

export function decodeStream(
  tail: OrcTail,
  columns: OrcStripeColumns,
  input: Buffer,
  id: number,
  kind: Stream,
  seek?: OrcStreamSeek,
): Buffer {
  const variant = columns.encryption?.columns.get(id);
  const cipher =
    variant === undefined
      ? undefined
      : columns.encryption?.ciphers.get(variant);
  if (cipher) {
    checkOrcStreamLength(input.length, tail.codec, tail.readLimits);
  }
  const data = cipher
    ? decryptOrcStream(input, id, kind, cipher, seek?.offset)
    : input;
  const decoded = readOrcStream(data, tail, seek?.partial);
  if (seek && seek.decompressed > decoded.length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid ORC decompressed row index position',
    );
  }
  return seek ? decoded.subarray(seek.decompressed) : decoded;
}
