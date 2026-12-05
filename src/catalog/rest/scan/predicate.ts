import type { ColumnPredicate } from '../../../predicate/expression/types.js';
import { catalogError } from '../../errors.js';
import {
  encodeCurrentPredicate,
  wireColumnName,
  type WirePredicate,
} from '../../../expression-json/encode.js';
import {
  comparisons,
  isComparison,
} from '../../../expression-json/operators.js';
import { columnPath } from '../../../metadata/schema/fields.js';
import type { Field, Primitive, Schema } from '../../../metadata/index.js';
import {
  bindScanPredicate,
  isOutsideFiniteFloatRange,
  type Predicate,
} from '../../../predicate/index.js';
import { wireDefault } from '../../../metadata/schema/wire-schema.js';
import { primitiveValue, transformType } from '../../../values/index.js';
import type { RestPlanningOptions } from './types.js';

const pushdownTypes = new Set([
  'int',
  'long',
  'float',
  'double',
  'string',
  'boolean',
]);

function unsafeFloatLiteral(value: unknown, type: unknown): boolean {
  if (typeof value !== 'number') {
    return false;
  }
  if (type === 'float') {
    return Math.fround(value) === 0 || isOutsideFiniteFloatRange(value);
  }
  return (type === 'double' || type === undefined) && value === 0;
}

function unsafeLegacyFloatFilter(
  column: ColumnPredicate,
  type: unknown,
): boolean {
  return 'value' in column
    ? unsafeFloatLiteral(column.value, type)
    : 'values' in column &&
        column.values.some((value) => unsafeFloatLiteral(value, type));
}

class LocalScanFilter extends Error {}

function legacyPredicate(
  schema: Schema,
  predicate: Predicate,
  redact: boolean,
  caseSensitive: boolean,
): WirePredicate | undefined {
  const { op } = predicate;
  if (op === 'bbox-intersects') {
    return;
  }
  if (op === 'and' || op === 'or') {
    const children: WirePredicate[] = [];
    for (const child of predicate.predicates) {
      const encoded = legacyPredicate(schema, child, redact, caseSensitive);
      if (encoded === undefined) {
        return;
      }
      children.push(encoded);
    }
    return children.length
      ? children.reduce((left, right) => ({ type: op, left, right }))
      : op === 'and';
  }
  if (op === 'not') {
    if (
      'column' in predicate.predicate &&
      predicate.predicate.op === 'in'
    ) {
      if (!predicate.predicate.values.length) {
        return true;
      }
      const encoded = legacyColumnPredicate(
        schema,
        predicate.predicate,
        redact,
        caseSensitive,
      );
      return encoded && typeof encoded === 'object'
        ? { ...encoded, type: 'not-in' }
        : encoded;
    }
    const child = legacyPredicate(
      schema,
      predicate.predicate,
      redact,
      caseSensitive,
    );
    return child === undefined ? undefined : { type: op, child };
  }
  if (!('column' in predicate)) {
    return;
  }
  return legacyColumnPredicate(schema, predicate, redact, caseSensitive);
}

function legacyColumnPredicate(
  schema: Schema,
  predicate: ColumnPredicate,
  redact: boolean,
  caseSensitive: boolean,
): WirePredicate | undefined {
  const { op } = predicate;
  const path = columnPath(schema.fields, predicate.column, caseSensitive);
  const field = path?.at(-1);
  if (!path || !field) {
    throw catalogError(
      'INVALID_ARGUMENT',
      `Unknown filter column ${String(predicate.column)}`,
    );
  }
  const name = wireColumnName(schema, path, caseSensitive);
  if (name === undefined) {
    return;
  }
  const source = field.type;
  const { transform } = predicate;
  const term =
    transform === undefined
      ? name
      : { type: 'transform', transform, term: name };
  const type =
    transform === undefined ? source : transformType(transform, source);
  if (!redact && unsafeLegacyFloatFilter(predicate, type)) {
    return;
  }
  if (!('value' in predicate) && !('values' in predicate)) {
    return { type: op, term };
  }
  if (typeof type !== 'string' || (!redact && !pushdownTypes.has(type))) {
    return;
  }
  return legacyLiteralPredicate(predicate, term, type, redact, path);
}

function legacyLiteralPredicate(
  predicate: ColumnPredicate,
  term: string | { type: string; transform: string; term: string },
  type: Primitive,
  redact: boolean,
  path: readonly Field[],
): WirePredicate | undefined {
  const { op, transform } = predicate;
  const encode = (value: unknown): unknown => {
    if (redact) {
      return '[redacted]';
    }
    const scalar = primitiveValue(type, value);
    if (
      typeof scalar === 'number' &&
      (!Number.isFinite(scalar) || Object.is(scalar, -0))
    ) {
      return;
    }
    return type === 'float' || type === 'double'
      ? wireDefault(type, scalar, true)
      : scalar;
  };
  if (op === 'in') {
    const values = predicate.values.map(encode);
    if (values.includes(undefined)) {
      return undefined;
    }
    if (values.length) {
      return { type: op, term, values };
    }
    return false;
  }
  if (!('value' in predicate)) {
    throw catalogError('INVALID_ARGUMENT', 'Missing scan filter literal');
  }
  const value = encode(predicate.value);
  const wireType = isComparison(op) ? comparisons[op] : op;
  if (value === undefined) {
    return;
  }
  const comparison = { type: wireType, term, value };
  if (redact || !isComparison(op) || op === 'eq' || op === 'neq') {
    return comparison;
  }
  return guardLegacyOrdering(
    comparison,
    path.some((part) => !part.required) || transform === 'void',
    type === 'float' || type === 'double',
  );
}

function guardLegacyOrdering(
  comparison: Record<string, unknown>,
  nullable: boolean,
  floating: boolean,
): WirePredicate {
  // These tests preserve the spec's results when Java rewrites NOT during
  // planning and evaluates legacy comparisons using its own ordering.
  const { term } = comparison;
  let guarded = comparison;
  if (nullable) {
    guarded = { type: 'and', left: { type: 'not-null', term }, right: guarded };
  }
  if (floating) {
    guarded = { type: 'and', left: { type: 'not-nan', term }, right: guarded };
  }
  return guarded;
}

export function wirePredicate(
  schema: Schema,
  predicate: Predicate,
  redact = false,
  encoding?: RestPlanningOptions['predicateEncoding'],
  caseSensitive = true,
): WirePredicate | undefined {
  bindScanPredicate(schema, predicate, false, caseSensitive);
  if (hasRuntimePredicate(predicate)) {
    return;
  }
  if (encoding === undefined || encoding === 'legacy') {
    return legacyPredicate(schema, predicate, redact, caseSensitive);
  }
  try {
    return encodeCurrentPredicate(schema, predicate, {
      redact,
      qualifyBuiltIns: true,
      caseSensitive,
      validateConstant(expression) {
        // Catalogs may compare signed zeros as equal or narrow a wide literal.
        if (!redact &&
          unsafeFloatLiteral(expression.value, expression['data-type'])) {
          throw new LocalScanFilter();
        }
      },
      encodeColumn(column) {
        if (column.op === 'bbox-intersects') {
          throw new LocalScanFilter();
        }
        return undefined;
      },
    });
  } catch (error) {
    if (!(error instanceof LocalScanFilter)) {
      throw error;
    }
  }
}

function hasRuntimePredicate(predicate: Predicate): boolean {
  if (predicate.op === 'runtime') {
    return true;
  }
  if (predicate.op === 'not') {
    return hasRuntimePredicate(predicate.predicate);
  }
  return (predicate.op === 'and' || predicate.op === 'or') &&
    Array.isArray(predicate.predicates) &&
    predicate.predicates.some(hasRuntimePredicate);
}
