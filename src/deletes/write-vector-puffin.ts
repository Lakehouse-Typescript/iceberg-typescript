import { requiredValue } from '../required-value.js';
import { encodeDeletionVector } from './deletion-vector.js';
import { rowPositionField } from '../metadata/schema/columns.js';
import type { LongLike } from '../metadata/index.js';
import { encodePuffin, type PuffinWriteOptions } from '../puffin/index.js';

export function writeDeletionVectorPuffin(
  vectors: { path: string; positions: Iterable<LongLike, unknown, unknown> }[],
  options?: Pick<PuffinWriteOptions, 'maxBlobBytes' | 'maxFooterBytes'>,
): {
  bytes: Buffer;
  blobs: { offset: bigint; length: bigint; cardinality: bigint }[];
} {
  const encoded = vectors.map(({ path, positions }) => ({
    path,
    ...encodeDeletionVector(positions),
  }));
  const puffin = encodePuffin(
    encoded.map(({ path, bytes, cardinality }) => ({
      type: 'deletion-vector-v1',
      fields: [rowPositionField.id],
      'snapshot-id': -1n,
      'sequence-number': -1n,
      data: bytes,
      properties: {
        'referenced-data-file': path,
        cardinality: String(cardinality),
      },
    })),
    options,
  );
  const blobs = puffin.blobs.map(({ offset, length }, index) => {
    const vector = requiredValue(
      encoded[index],
      "writeDeletionVectorPuffin encoded element",
    );
    return { offset, length, cardinality: vector.cardinality };
  });
  return { bytes: puffin.bytes, blobs };
}
