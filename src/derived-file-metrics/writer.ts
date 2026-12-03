import type { Row } from '../rows/index.js';
import type {
  Primitive,
  TableMetadata,
  Schema,
  PartitionSpec,
  Field,
} from '../metadata/index.js';
import type { ContentFileDescriptor } from '../manifests/index.js';
import type { ColumnMetrics } from '../metrics/index.js';
import type { TransformResolver } from '../partition/runtime-transform.js';
import type { WriteDefaultFunctionResolver } from '../predicate/index.js';
import { statsOnlyFieldType } from '../metadata/metrics/fields.js';
import { bindStoredRowValue } from '../predicate/index.js';
import { parseStoredValueExpression } from '../expression-json/decode.js';
import { defaultPromotion } from '../metadata/schema/field-values.js';
import { includePath, fieldPath } from '../metadata/schema/fields.js';
import type { FileIO } from '../io/files/file-io.js';
import type { EncryptionOptions } from '../encryption/index.js';
import { derivedValueSummary } from '../metrics/index.js';
import { readRows } from '../io/read/data-file.js';
import type { StatsFunctionResolver } from './types.js';

interface FileStatistic {
  id: number;
  type: Primitive;
}
interface PartitionStatistic extends FileStatistic {
  name: string;
}
interface ExpressionStatistic extends FileStatistic {
  evaluate(row: Row): unknown;
}

function applyMetric(
  file: ContentFileDescriptor,
  { id, type }: FileStatistic,
  value: ColumnMetrics,
  scale = 1n,
): void {
  (file.valueCounts ??= new Map()).set(id, file.recordCount);
  (file.nullCounts ??= new Map()).set(id, value.nulls * scale);
  if (type === 'float' || type === 'double') {
    (file.nanCounts ??= new Map()).set(id, value.nans * scale);
  }
  if (value.lower !== null) {
    (file.lowerBounds ??= new Map()).set(id, value.lower);
  }
  if (value.upper !== null) {
    (file.upperBounds ??= new Map()).set(id, value.upper);
  }
}

export function prepareDerivedFileMetrics(
  table: TableMetadata,
  schema: Schema,
  spec: PartitionSpec,
  functions?: StatsFunctionResolver,
  transformResolver?: TransformResolver,
  excluded?: ReadonlySet<number>,
) {
  if (!table['stats-fields']?.length) {
    return;
  }
  const partitionFields: PartitionStatistic[] = [];
  const expressions: ExpressionStatistic[] = [];
  const projectedFieldIds = new Set<number>();
  const resolveFunction: WriteDefaultFunctionResolver | undefined =
    functions &&
    ((...args) => {
      const resolved = functions(...args);
      return resolved?.deterministic === true ? resolved : undefined;
    });
  for (const field of table['stats-fields']) {
    const type = statsOnlyFieldType(table, field, transformResolver);
    if (type === undefined) {
      continue;
    }
    const statsFieldId = field['field-id'];
    if (field.type === 'partition-value') {
      const partition = spec.fields.find(
        (part) => part['field-id'] === field['partition-field-id'],
      );
      if (partition) {
        partitionFields.push({ id: statsFieldId, type, name: partition.name });
      }
    } else if (field.type === 'expr-value') {
      try {
        const boundExpression = bindStoredRowValue(
          schema,
          parseStoredValueExpression(schema, field.expr),
          type,
          resolveFunction,
        );
        if (
          excluded &&
          [...boundExpression.fieldIds].some((id) => excluded.has(id))
        ) {
          continue;
        }
        const promote = defaultPromotion(boundExpression.type, type);
        expressions.push({
          id: statsFieldId,
          type,
          evaluate: (row) => promote(boundExpression.evaluate(row)),
        });
        for (const sourceFieldId of boundExpression.fieldIds) {
          projectedFieldIds.add(sourceFieldId);
        }
      } catch {
        // Unsupported, unbound or incompatible expressions do not have usable
        // statistics.
      }
    }
  }
  if (partitionFields.length === 0 && expressions.length === 0) {
    return;
  }
  let fields: Field[] = [];
  for (const projectedFieldId of projectedFieldIds) {
    const path = fieldPath(schema.fields, projectedFieldId);
    fields = includePath(fields, path ?? []);
  }
  const projection = { ...schema, fields };
  const constantsOnly = fields.length === 0;
  return async (
    io: FileIO,
    files: readonly ContentFileDescriptor[],
    encryption?: EncryptionOptions,
    signal?: AbortSignal,
  ): Promise<void> => {
    for (const file of files) {
      signal?.throwIfAborted();
      for (const stat of partitionFields) {
        const summary = derivedValueSummary(stat.type);
        summary.add(file.partition[stat.name]);
        applyMetric(file, stat, summary.finish(), file.recordCount);
      }
      if (!expressions.length) {
        continue;
      }
      const active = new Map(
        expressions.map((stat) => [stat, derivedValueSummary(stat.type)]),
      );
      const add = (row: Row) => {
        for (const [stat, summary] of active) {
          try {
            summary.add(stat.evaluate(row));
          } catch {
            active.delete(stat);
          }
        }
        return active.size > 0;
      };
      if (constantsOnly) {
        add({});
      } else {
        const complete = await summarizeExpressionRows(
          io, table, file, projection, add, encryption, signal,
        );
        if (!complete) {
          continue;
        }
      }
      for (const [stat, summary] of active) {
        applyMetric(
          file,
          stat,
          summary.finish(),
          constantsOnly ? file.recordCount : 1n,
        );
      }
    }
  };
}

async function summarizeExpressionRows(
  io: FileIO,
  table: TableMetadata,
  file: ContentFileDescriptor,
  projection: Schema,
  add: (row: Row) => boolean,
  encryption: EncryptionOptions | undefined,
  signal: AbortSignal | undefined,
): Promise<boolean> {
  // Read the finalized values so physical encoding, defaults and file
  // rolling are reflected in each bound.
  // Some write credentials cannot read staged files. In that case leave
  // these optional metrics unset.
  try {
    let seen = 0n;
    for await (const row of readRows(
      io,
      file,
      projection,
      {
        tableLocation: table.location,
        ...(signal && { parquetReadSignal: signal }),
      },
      encryption,
    )) {
      signal?.throwIfAborted();
      if (!add(row)) {
        break;
      }
      seen++;
    }
    return seen === file.recordCount;
  } catch {
    signal?.throwIfAborted();
    return false;
  }
}
