import { IcebergError } from '../../errors.js';
import { columnPath, nestedValue } from '../../metadata/schema/fields.js';
import { string } from '../../metadata/schema/values.js';
import type { Field, IcebergType, Schema } from '../../metadata/index.js';
import type { Row } from '../../rows/index.js';
import {
  applyTransform, decimalValue, partitionParameter, primitiveValue,
  transformType,
} from '../../values/index.js';
import { bindNullPredicate, testSpecial, truncatedCoefficient }
  from '../expression/comparison.js';
import { projectField, projectPrefix } from '../partition.js';
import {
  mayMatchKind, prefixMightMatch, statsMetricsField, statsTransformKey,
  valueKinds,
} from '../statistics.js';
import type {
  BoundPredicate, ColumnPredicate, Evaluate, MetricsField, PartitionTest,
  PredicateMetrics, PrefixPredicate, SpecialPredicate,
} from '../expression/types.js';

export interface BoundColumn {
  path: Field[];
  field: Field;
  id: number;
  transform: string | undefined;
  /** The column type, or the transform's result type. */
  type: IcebergType;
  /** Row and column tests receive an unscaled decimal coefficient. */
  unscaledDecimal: boolean;
  name: string;
  metricsField(file: PredicateMetrics): MetricsField | undefined;
  /**
   * Projects a test on the column onto partition values. Transformed columns
   * cannot be projected.
   */
  project(test: PartitionTest): BoundPredicate['project'];
  /**
   * Completes a predicate with row and column batch evaluation. For
   * untransformed columns, it also adds
   * `allMatch`, which holds when no row can match the negated predicate.
   */
  bind(
    metrics: Omit<BoundPredicate, 'evaluate' | 'bindColumns'>,
    match: Evaluate<unknown>,
    columnMatch?: () => Evaluate<unknown>,
  ): BoundPredicate;
}

export function bindColumn(
  schema: Schema,
  predicate: ColumnPredicate,
  caseSensitive: boolean,
): BoundColumn {
  const path = columnPath(schema.fields, predicate.column, caseSensitive);
  const field = path?.at(-1);
  if (!path || !field) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown filter column ${String(predicate.column)}`,
    );
  }
  const { id } = field;
  const { transform } = predicate;
  const sourceType = field.type;
  const type =
    transform === undefined ? sourceType : transformType(transform, sourceType);
  const parameter = transform && typeof type === 'string' &&
      type.startsWith('decimal(') ? partitionParameter(transform) : undefined;
  const decimalWidth = parameter?.kind === 'truncate'
    ? BigInt(parameter.width) : undefined;
  const statsKey = statsTransformKey(id, sourceType, transform ?? 'identity');
  const metric =
    transform === undefined
      ? {
          id,
          nullableParent: path.slice(0, -1).some((parent) => !parent.required),
        }
      : undefined;
  const name = path.map((part) => part.name).join('.');
  const readRow: (row: Row) => unknown =
    path.length === 1
      ? (row) =>
          row != null && typeof row === 'object' && Object.hasOwn(row, name)
            ? (row[name] ?? null)
            : null
      : (row) => nestedValue(row, path);
  function evaluateWith<Input>(
    read: (input: Input) => unknown,
    test: Evaluate<unknown>,
  ): Evaluate<Input> {
    if (decimalWidth !== undefined && typeof type === 'string') {
      return (input) => {
        const value = read(input);
        return test(truncatedCoefficient(
          value == null ? null : decimalValue(type, value), decimalWidth,
        ));
      };
    }
    return transform === undefined
      ? (input) => test(read(input))
      : (input) => test(applyTransform(transform, sourceType, read(input)));
  }
  return {
    path,
    field,
    id,
    transform,
    type,
    unscaledDecimal: decimalWidth !== undefined,
    name,
    metricsField: (file) => statsMetricsField(file, metric, statsKey),
    project: (test) =>
      transform === undefined ? projectField(field, test) : () => () => true,
    bind(metrics, match, columnMatch) {
      const bound: BoundPredicate = {
        ...metrics,
        evaluate: evaluateWith(readRow, match),
        bindColumns(bindPath) {
          const read = bindPath(path);
          if (read) {
            return evaluateWith(read, columnMatch?.() ?? match);
          }
        },
      };
      if (transform === undefined) {
        bound.allMatch = (file, negated = false) =>
          file.tightStats !== false &&
          file.valueCounts?.get(id) === file.recordCount &&
          !bound.mightMatch(file, !negated);
      }
      return bound;
    },
  };
}

export function bindPrefix(
  column: BoundColumn,
  predicate: PrefixPredicate,
): BoundPredicate {
  const { id, type, name, metricsField } = column;
  if (type !== 'string' || typeof predicate.value !== 'string') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Prefix predicate requires a string column and value for ${name}`,
    );
  }
  const prefix = primitiveValue('string', predicate.value);
  const startsWith = predicate.op === 'starts-with';
  return column.bind(
    {
      fieldIds: new Set([id]),
      mightMatch: (file, negated = false) => {
        const field = metricsField(file);
        return (
          !field ||
          prefixMightMatch(
            file,
            field,
            prefix,
            startsWith !== negated,
            startsWith === negated,
          )
        );
      },
      project: column.transform === undefined
        ? projectPrefix(column.field, prefix, startsWith)
        : () => () => true,
    },
    (raw) =>
      (raw != null && string(raw, 'prefix operand').startsWith(prefix)) ===
      startsWith,
  );
}

export function bindSpecial(
  column: BoundColumn,
  predicate: SpecialPredicate,
): BoundPredicate {
  const { id, type, name, metricsField } = column;
  const mode = predicate.op;
  if (
    (mode === 'is-nan' || mode === 'not-nan') &&
    type !== 'float' &&
    type !== 'double'
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `NaN predicate requires a floating-point column ${name}`,
    );
  }
  if (type === 'unknown') {
    return bindNullPredicate(new Set([id]), mode);
  }
  const matches = (value: unknown) => testSpecial(value, mode);
  return column.bind(
    {
      fieldIds: new Set([id]),
      project: column.project({ op: mode }),
      mightMatch: (file, negated = false) => {
        const field = metricsField(file);
        return (
          file.recordCount > 0n &&
          (!field ||
            mayMatchKind(
              valueKinds(file, field, type === 'float' || type === 'double'),
              matches,
              negated,
            ))
        );
      },
    },
    matches,
  );
}
