import type { EncryptionOptions } from '../../encryption/index.js';
import { columnPath, fieldPath } from '../../metadata/schema/fields.js';
import type { FileIO } from '../../io/files/file-io.js';
import { isIcebergPrimitive } from '../../metadata/index.js';
import {
  statisticsSnapshotId, tableStatisticsEntries, tableStatisticsFile,
} from '../../metadata/metrics/statistics.js';
import type {
  Schema,
  Snapshot,
  StatisticsBlobMetadata,
  TableMetadata,
} from '../../metadata/index.js';
import { encodeSingleValue, hasBounds } from '../../metrics/bounds-values.js';
import type {
  LiteralExpression, Predicate, ReferenceExpression,
} from '../../predicate/expression/types.js';
import type { ReadLimits } from '../../io/read/limits.js';
import { compactThetaEstimate } from '../../metrics/theta.js';

const thetaType = 'apache-datasketches-theta-v1';

function directLookup(
  where: Predicate,
): {
  reference: ReferenceExpression;
  literals: readonly LiteralExpression[];
} | undefined {
  if (where.op !== 'eq' && where.op !== 'in') {
    return;
  }
  if ('column' in where) {
    if (where.transform !== undefined) {
      return;
    }
    const values = 'value' in where ? [where.value] : where.values;
    return {
      reference: { type: 'reference', name: where.column },
      literals: values.map((value) => ({ type: 'literal', value })),
    };
  }
  if (where.op === 'in') {
    if (where.child.type === 'reference') {
      return { reference: where.child, literals: where.values };
    }
  } else if (
    where.left.type === 'reference' &&
    where.right.type === 'literal'
  ) {
    return { reference: where.left, literals: [where.right] };
  } else if (
    where.right.type === 'reference' &&
    where.left.type === 'literal'
  ) {
    return { reference: where.right, literals: [where.left] };
  }
}

function nonnegativeDecimal(value: string | undefined): bigint | undefined {
  if (value === undefined || !/^\d+$/.test(value)) {
    return;
  }
  return BigInt(value);
}

async function snapshotNdv(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  field: number,
  { encryption, readLimits }: EstimateScanRowsOptions,
): Promise<bigint | undefined> {
  const id = snapshot['snapshot-id'];
  const sequence = snapshot['sequence-number'] ?? 0n;
  const matches = ({
    type,
    fields,
    'snapshot-id': snapshotId,
    'sequence-number': sequenceNumber,
  }: StatisticsBlobMetadata) =>
    type === thetaType &&
    fields.length === 1 &&
    fields[0] === field &&
    snapshotId === id &&
    sequenceNumber === sequence;
  const { readRegisteredTableStatistics } =
    await import('../../metrics/table-statistics.js');
  for (const raw of tableStatisticsEntries(table)) {
    if (statisticsSnapshotId(raw) !== id) {
      continue;
    }
    try {
      const descriptor = tableStatisticsFile(raw);
      const candidates = descriptor['blob-metadata'].filter(matches);
      if (!candidates.length) {
        continue;
      }
      for (const candidate of candidates) {
        const ndv = nonnegativeDecimal(candidate.properties?.ndv);
        if (ndv !== undefined) {
          return ndv;
        }
      }
      const file = await readRegisteredTableStatistics(io, table, descriptor, {
        ...(encryption && { encryption }),
        ...(readLimits && { readLimits }),
      });
      for (const [index, blob] of file.blobs.entries()) {
        if (!matches(blob)) {
          continue;
        }
        const ndv = nonnegativeDecimal(blob.properties?.ndv) ??
          compactThetaEstimate(await file.readBlob(index));
        if (ndv !== undefined) {
          return ndv;
        }
      }
    } catch {
      // Other statistics files may still provide this estimate.
    }
  }
}

export interface EstimateScanRowsOptions {
  where: Predicate;
  caseSensitive?: boolean | undefined;
  encryption?: EncryptionOptions | undefined;
  readLimits?: ReadLimits | undefined;
}

export async function estimateScanRows(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  schema: Schema,
  candidates: bigint,
  options: EstimateScanRowsOptions,
): Promise<bigint | undefined> {
  const { where, caseSensitive } = options;
  const lookup = directLookup(where);
  if (!lookup) {
    return;
  }
  const { reference, literals } = lookup;
  const path =
    'id' in reference
      ? fieldPath(schema.fields, reference.id)
      : columnPath(schema.fields, reference.name, caseSensitive);
  const field = path?.at(-1);
  if (
    !field ||
    typeof field.type !== 'string' ||
    !isIcebergPrimitive(field.type) ||
    !hasBounds(field.type)
  ) {
    return;
  }
  const type = field.type;
  if (
    literals.some(
      (literal) =>
        literal.value == null ||
        (literal['data-type'] !== undefined && literal['data-type'] !== type),
    )
  ) {
    return;
  }
  if (!literals.length || candidates === 0n) {
    return 0n;
  }
  const distinctLiterals = BigInt(
    new Set(
      literals.map((literal) =>
        Buffer.from(encodeSingleValue(type, literal.value)).toString('hex'),
      ),
    ).size,
  );
  const ndv = await snapshotNdv(io, table, snapshot, field.id, options);
  if (ndv === undefined) {
    return;
  }
  if (ndv === 0n) {
    return 0n;
  }
  const records =
    nonnegativeDecimal(snapshot.summary?.['total-records']) ?? candidates;
  const estimated =
    ((records > candidates ? records : candidates) * distinctLiterals +
      ndv -
      1n) /
    ndv;
  return estimated < candidates ? estimated : candidates;
}
