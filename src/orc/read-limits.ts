import {
  checkReadLimit, hasOrcReadLimits, readLimit,
} from '../io/read/limits.js';
import type { OrcReadLimitOptions } from '../io/read/limits.js';
import { IcebergError } from '../errors.js';
import { bytesPerMebibyte } from '../units/bytes.js';

export const defaultOrcDecodedStreamBytes = 256 * bytesPerMebibyte;
export const defaultOrcValueLimit = 10_000_000;
const maxArrayLength = 0xffffffff;

export interface OrcStreamLimits {
  storedBytes: number;
  decodedBytes: number;
}

export interface OrcReadLimits extends OrcStreamLimits {
  dictionaryItems: number;
  collectionItems: number;
}

export interface OrcStreamFormat {
  codec: number;
  blockSize: number;
  readLimits?: OrcReadLimits | undefined;
}

export function orcReadLimits(
  limits: OrcReadLimitOptions | undefined,
): OrcReadLimits | undefined {
  if (!limits || !hasOrcReadLimits(limits)) {
    return;
  }
  return {
    storedBytes: readLimit(
      limits.orcStoredStreamBytes, Number.MAX_SAFE_INTEGER,
      'orcStoredStreamBytes',
    ),
    decodedBytes: readLimit(
      limits.orcDecodedStreamBytes, defaultOrcDecodedStreamBytes,
      'orcDecodedStreamBytes',
    ),
    dictionaryItems: readLimit(
      limits.orcDictionaryItems, defaultOrcValueLimit, 'orcDictionaryItems',
    ),
    collectionItems: Math.min(maxArrayLength, readLimit(
      limits.orcCollectionItems, defaultOrcValueLimit, 'orcCollectionItems',
    )),
  };
}

export function checkOrcStreamLength(
  length: number,
  codec: number,
  limits: OrcStreamLimits | undefined,
): void {
  if (limits) {
    checkReadLimit(
      length, limits.storedBytes, 'ORC stored stream size', 'bytes',
      'orcStoredStreamBytes',
    );
  }
  if (codec === 0) {
    checkReadLimit(
      length, limits?.decodedBytes ?? defaultOrcDecodedStreamBytes,
      'ORC decoded stream size', 'bytes', 'orcDecodedStreamBytes',
    );
  }
}

export function orcDictionarySize(
  size: bigint,
  limits: OrcReadLimits | undefined,
): number {
  if (size > BigInt(maxArrayLength)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC dictionary size');
  }
  checkReadLimit(
    size, limits?.dictionaryItems ?? defaultOrcValueLimit,
    'ORC dictionary item count', 'items', 'orcDictionaryItems',
  );
  return Number(size);
}

export function orcCollectionSize(
  lengths: readonly number[],
  limits: OrcReadLimits | undefined,
): number {
  const limit = limits?.collectionItems ?? defaultOrcValueLimit;
  let size = 0;
  for (const length of lengths) {
    if (length > limit - size) {
      checkReadLimit(
        BigInt(size) + BigInt(length), limit, 'ORC collection item count',
        'items', 'orcCollectionItems',
      );
    }
    size += length;
  }
  return size;
}
