import { requiredValue } from '../required-value.js';
import { IcebergError } from '../errors.js';
import { jsonDefault } from '../metadata/schema/field-values.js';
import {
  builtInFunctionName, parseFunctionReference,
} from '../expressions/function.js';
import {
  columnPath,
  fieldPath,
  projectionPath,
} from '../metadata/schema/fields.js';
import { validateIcebergType } from '../metadata/schema/schema.js';
import type { Field, IcebergType, Schema } from '../metadata/index.js';
import { wireDefault, wireType } from '../metadata/schema/wire-schema.js';
import type { Predicate, ValueExpression } from '../predicate/index.js';
import { partitionParameter, transformType } from '../values/index.js';
import type {
  ColumnPredicate, LiteralExpression,
} from '../predicate/expression/types.js';
import { comparisons, isComparison } from './operators.js';
import { UnsupportedIcebergWireExpression } from '../error-definitions.js';


export type WirePredicate = boolean | Record<string, unknown>;

interface ExpressionEncoding {
  redact?: boolean;
  qualifyBuiltIns?: boolean;
  caseSensitive?: boolean;
  validateConstant?(expression: LiteralExpression): void;
  encodeColumn?(
    predicate: ColumnPredicate,
    valueType: IcebergType,
  ): WirePredicate | undefined;
}

export { UnsupportedIcebergWireExpression } from '../error-definitions.js';

function currentLiteral(
  expression: LiteralExpression,
  redact: boolean | undefined,
): unknown {
  if (redact) {
    return '[redacted]';
  }
  const { value } = expression;
  let inferred: 'binary' | 'long' | undefined;
  if (typeof value === 'bigint') {
    inferred = 'long';
  } else if (value instanceof Uint8Array) {
    inferred = 'binary';
  } else {
    inferred = undefined;
  }
  const type = expression['data-type'] ?? inferred;
  if (value === undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'An Iceberg expression literal needs a value',
    );
  }
  if (
    (typeof value === 'number' && !Number.isFinite(value)) ||
    ((type === 'float' || type === 'double') && typeof value === 'string')
  ) {
    throw new UnsupportedIcebergWireExpression(
      'An Iceberg expression cannot encode a non-finite JSON number',
    );
  }
  if (type !== undefined) {
    validateIcebergType(type);
    const normalized = jsonDefault(type, value, 'expression literal');
    const wire = wireDefault(
      type,
      typeof type === 'string' ? normalized : value,
      true,
    );
    return {
      type: 'literal',
      'data-type': typeof type === 'string' ? type : wireType(type),
      value: wire,
    };
  }
  if (
    typeof value === 'number' &&
    Number.isInteger(value) &&
    !Number.isSafeInteger(value)
  ) {
    // Use a floating-point token so a JSON reader does not recover this number
    // as an integer.
    return wireDefault('double', value);
  }
  if (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    (typeof value === 'number' && Number.isFinite(value))
  ) {
    return value;
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    'An Iceberg expression needs a finite scalar or an explicit literal type',
  );
}

function currentConstant(
  expression: LiteralExpression,
  label: string,
  options: ExpressionEncoding,
): unknown {
  const type = expression['data-type'];
  if (type !== undefined && typeof type !== 'string') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${label} requires primitive literal values`,
    );
  }
  if (expression.value === null || Number.isNaN(expression.value)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${label} cannot use a null or NaN literal`,
    );
  }
  options.validateConstant?.(expression);
  return currentLiteral(expression, options.redact);
}

export function wireColumnName(
  schema: Schema,
  path: readonly Field[],
  caseSensitive = true,
): string | undefined {
  if (path.some((field) => field.name.includes('.'))) {
    return;
  }
  const name = path.map((field) => field.name).join('.');
  if (
    path.length === 1 ||
    projectionPath(schema.fields, name, caseSensitive)?.at(-1)?.id ===
      path.at(-1)?.id
  ) {
    return name;
  }
}

function currentReference(
  schema: Schema,
  expression: Extract<ValueExpression, { type: 'reference' }>,
  caseSensitive?: boolean,
): Record<string, unknown> {
  if ('id' in expression) {
    if (!fieldPath(schema.fields, expression.id)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown filter field ID ${expression.id}`,
      );
    }
    return { type: 'reference', id: expression.id };
  }
  const path = columnPath(schema.fields, expression.name, caseSensitive);
  const field = path?.at(-1);
  if (!path || !field) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown filter column ${String(expression.name)}`,
    );
  }
  const name = wireColumnName(schema, path, caseSensitive);
  return name === undefined
    ? { type: 'reference', id: field.id }
    : { type: 'reference', name };
}

function currentValue(
  schema: Schema,
  expression: ValueExpression,
  options: ExpressionEncoding,
): unknown {
  switch (expression.type) {
    case 'literal':
      return currentLiteral(expression, options.redact);
    case 'reference':
      return currentReference(schema, expression, options.caseSensitive);
    case 'apply': {
      const ref = parseFunctionReference(expression.function);
      const builtIn = options.qualifyBuiltIns && builtInFunctionName(ref);
      const argumentOptions: ExpressionEncoding = options.encodeColumn
        ? {
            ...options,
            encodeColumn() {
              throw new UnsupportedIcebergWireExpression(
                'Use expression operands for predicates in REST function ' +
                  'arguments',
              );
            },
          }
        : options;
      return {
        type: 'apply',
        function: builtIn
          ? { catalog: 'iceberg_functions', identifier: [builtIn] }
          : ref,
        arguments: expression.arguments.map((argument) =>
          'op' in argument
            ? encodeCurrentPredicate(schema, argument, argumentOptions)
            : currentValue(schema, argument, options),
        ),
      };
    }
    case 'extract':
      throw new UnsupportedIcebergWireExpression(
        'Variant extract has no standard Iceberg expression encoding',
      );
  }
}

function currentColumnPredicate(
  schema: Schema,
  predicate: ColumnPredicate,
  options: ExpressionEncoding,
): WirePredicate {
  const { op } = predicate;
  const type = isComparison(op) ? comparisons[op] : op;
  const path = columnPath(
    schema.fields,
    predicate.column,
    options.caseSensitive,
  );
  const field = path?.at(-1);
  if (!field) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown filter column ${String(predicate.column)}`,
    );
  }
  const valueType =
    predicate.transform === undefined
      ? field.type
      : transformType(predicate.transform, field.type);
  const encoded = options.encodeColumn?.(predicate, valueType);
  if (encoded !== undefined) {
    return encoded;
  }
  if (op === 'bbox-intersects') {
    throw new UnsupportedIcebergWireExpression(
      'Bounding-box intersection has no standard Iceberg expression encoding',
    );
  }
  const reference: ValueExpression = {
    type: 'reference',
    name: predicate.column,
  };
  let child = currentValue(schema, reference, options);
  if (predicate.transform !== undefined) {
    const parameter = requiredValue(
      partitionParameter(predicate.transform),
      "currentColumnPredicate lookup result",
    );
    const name = parameter.kind;
    if (name === 'void') {
      throw new UnsupportedIcebergWireExpression(
        'The void transform has no Iceberg expression function',
      );
    }
    const args: ValueExpression[] =
      parameter && 'width' in parameter
        ? [{ type: 'literal', value: parameter.width }, reference]
        : [reference];
    child = currentValue(
      schema,
      {
        type: 'apply',
        function: { catalog: 'iceberg_functions', identifier: [name] },
        arguments: args,
      },
      options,
    );
  }
  if (!('value' in predicate) && !('values' in predicate)) {
    return { type, child };
  }
  if (typeof valueType !== 'string') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Cannot encode a literal for ${field.name}`,
    );
  }
  const label = 'values' in predicate ? 'Set predicate' : 'Comparison';
  const literal = (value: unknown) =>
    currentConstant(
      { type: 'literal', 'data-type': valueType, value },
      label,
      options,
    );
  return 'values' in predicate
    ? { type, child, values: predicate.values.map(literal) }
    : { type, left: child, right: literal(predicate.value) };
}

export function encodeCurrentPredicate(
  schema: Schema,
  predicate: Predicate,
  options: ExpressionEncoding = {},
): WirePredicate {
  const { op } = predicate;
  if (predicate.op === 'runtime') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Runtime predicates cannot be serialized for REST planning',
    );
  }
  if ('predicates' in predicate) {
    const children = predicate.predicates.map((child) =>
      encodeCurrentPredicate(schema, child, options),
    );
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
      const encoded = currentColumnPredicate(
        schema,
        predicate.predicate,
        options,
      );
      return typeof encoded === 'object'
        ? { ...encoded, type: 'not-in' }
        : encoded;
    }
    return {
      type: op,
      child: encodeCurrentPredicate(schema, predicate.predicate, options),
    };
  }
  if ('column' in predicate) {
    return currentColumnPredicate(schema, predicate, options);
  }
  const type = isComparison(op) ? comparisons[op] : op;
  if ('child' in predicate) {
    const child = currentValue(schema, predicate.child, options);
    return 'values' in predicate
      ? {
          type,
          child,
          values: predicate.values.map((value) =>
            currentConstant(value, 'Set predicate', options),
          ),
        }
      : { type, child };
  }
  const operand = (expression: ValueExpression) =>
    expression.type === 'literal'
      ? currentConstant(expression, 'Comparison', options)
      : currentValue(schema, expression, options);
  return {
    type,
    left: operand(predicate.left),
    right: operand(predicate.right),
  };
}

export function serializeIcebergPredicate(
  schema: Schema,
  predicate: Predicate,
): boolean | Record<string, unknown> {
  return encodeCurrentPredicate(schema, predicate);
}
