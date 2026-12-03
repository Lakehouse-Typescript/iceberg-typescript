import {
  isStoredValueExpression,
  array,
  integer,
  isArray,
  isRecord,
  object,
  string,
} from '../metadata/schema/values.js';
import { IcebergError } from '../errors.js';
import type {
  Comparison, Prefix, Special,
} from '../predicate/expression/types.js';
import { parseFunctionReference } from './function.js';
import { validateIcebergType } from '../metadata/schema/schema.js';

export const comparisons = {
  eq: 'eq',
  neq: 'not-eq',
  lt: 'lt',
  lte: 'lt-eq',
  gt: 'gt',
  gte: 'gt-eq',
} satisfies Record<Comparison, string>;
export function isComparison(key: string): key is Comparison {
  return Object.hasOwn(comparisons, key);
}
const fromComparison = new Map<string, Comparison>();
for (const key of Object.keys(comparisons)) {
  if (isComparison(key)) {
    fromComparison.set(comparisons[key], key);
  }
}

export interface PredicateSyntax {
  type: string;
  comparison: Comparison | undefined;
  prefix: Prefix | undefined;
  special: Special | undefined;
  set: boolean;
}

export function predicateSyntax(type: string): PredicateSyntax {
  const comparison = fromComparison.get(type);
  const prefix =
    type === 'starts-with' || type === 'not-starts-with' ? type : undefined;
  const special =
    type === 'is-null' ||
    type === 'not-null' ||
    type === 'is-nan' ||
    type === 'not-nan'
      ? type
      : undefined;
  const set = type === 'in' || type === 'not-in';
  return { type, comparison, prefix, special, set };
}

export type StoredPredicate = boolean | Readonly<Record<string, unknown>>;

type ReadReference = (id: number) => void;

function properties(
  value: Readonly<Record<string, unknown>>,
  permitted: readonly string[],
): void {
  if (Object.keys(value).some((key) => !permitted.includes(key))) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Invalid stored expression properties',
    );
  }
}

export { isStoredValueExpression } from '../metadata/schema/values.js';

export function isStoredPredicate(value: unknown): boolean {
  const kind =
    isRecord(value) && typeof value.type === 'string' ? value.type : '';
  const syntax = predicateSyntax(kind);
  return (
    kind === 'and' ||
    kind === 'or' ||
    kind === 'not' ||
    syntax.special !== undefined ||
    syntax.comparison !== undefined ||
    syntax.prefix !== undefined ||
    syntax.set
  );
}

function literal(value: unknown): void {
  if (
    value === undefined ||
    (typeof value === 'number' && !Number.isFinite(value))
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Invalid stored expression literal',
    );
  }
  if (isStoredValueExpression(value)) {
    if (value.type !== 'literal') {
      throw new IcebergError(
        'INVALID_METADATA',
        'Expected a literal in a stored expression',
      );
    }
    properties(value, ['type', 'value', 'data-type']);
    if (!Object.hasOwn(value, 'value') || value.value === undefined) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Missing stored literal value',
      );
    }
    if (Object.hasOwn(value, 'data-type')) {
      validateIcebergType(value['data-type']);
    }
  }
}

function comparisonConstant(input: unknown, type?: unknown): void {
  const wrapped = isStoredValueExpression(input) && input.type === 'literal';
  const value = wrapped ? input.value : input;
  const declared = wrapped ? input['data-type'] : type;
  if (
    value === null ||
    Number.isNaN(value) ||
    ((declared === 'float' || declared === 'double') && value === 'NaN')
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      'A stored comparison cannot use a null or NaN literal',
    );
  }
}

export function validateStoredValue(
  value: unknown,
  reference?: ReadReference,
): void {
  if (!isStoredValueExpression(value) || value.type === 'literal') {
    literal(value);
    return;
  }
  if (value.type === 'reference') {
    if (!reference) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Write-default expressions cannot reference fields',
      );
    }
    properties(value, ['type', 'id']);
    reference(integer(value.id, 'stored expression field ID'));
    return;
  }
  properties(value, ['type', 'function', 'arguments']);
  parseFunctionReference(value.function);
  for (const argument of array(value.arguments, 'stored function arguments')) {
    if (isStoredPredicate(argument)) {
      validateStoredPredicate(argument, reference);
    } else {
      validateStoredValue(argument, reference);
    }
  }
}

export function validateStoredPredicate(
  raw: unknown,
  reference?: ReadReference,
): asserts raw is StoredPredicate {
  if (typeof raw === 'boolean') {
    return;
  }
  const predicate = object(raw, 'stored predicate');
  const type = string(predicate.type, 'stored predicate type');
  const { comparison, prefix, special, set } = predicateSyntax(type);
  if (type === 'and' || type === 'or') {
    properties(predicate, ['type', 'left', 'right']);
    validateStoredPredicate(predicate.left, reference);
    validateStoredPredicate(predicate.right, reference);
  } else if (type === 'not') {
    properties(predicate, ['type', 'child']);
    validateStoredPredicate(predicate.child, reference);
  } else if (special !== undefined) {
    properties(predicate, ['type', 'child']);
    validateStoredValue(predicate.child, reference);
  } else if (comparison !== undefined || prefix !== undefined) {
    properties(predicate, ['type', 'left', 'right']);
    validateStoredValue(predicate.left, reference);
    validateStoredValue(predicate.right, reference);
    comparisonConstant(predicate.left);
    comparisonConstant(predicate.right);
  } else if (set) {
    properties(predicate, ['type', 'child', 'values']);
    validateStoredValue(predicate.child, reference);
    const raw = predicate.values;
    if (isArray(raw)) {
      for (const value of raw) {
        literal(value);
        comparisonConstant(value);
      }
    } else {
      const values = object(raw, 'stored literal set');
      properties(values, ['type', 'values', 'data-type']);
      if (values.type !== 'literals' || values['data-type'] == null) {
        throw new IcebergError(
          'INVALID_METADATA',
          'Invalid stored literal set',
        );
      }
      validateIcebergType(values['data-type']);
      for (const value of array(values.values, 'stored literal values')) {
        literal(value);
        comparisonConstant(value, values['data-type']);
      }
    }
  } else {
    throw new IcebergError(
      'INVALID_METADATA',
      'Unknown stored predicate ' + type,
    );
  }
}
