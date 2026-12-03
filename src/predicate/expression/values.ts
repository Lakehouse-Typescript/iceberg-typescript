import { IcebergError } from '../../errors.js';
import { builtInFunctionName } from '../../expressions/function.js';
import {
  columnPath,
  fieldPath,
  nestedValue,
} from '../../metadata/schema/fields.js';
import { jsonDefault } from '../../metadata/schema/field-values.js';
import { validateIcebergType } from '../../metadata/schema/schema.js';
import { isArray } from '../../metadata/schema/values.js';
import type { IcebergType, Schema } from '../../metadata/index.js';
import { hasBounds } from '../../metrics/bounds-values.js';
import { applyTransform, int32, transformType } from '../../values/index.js';
import { extractVariant, normalizedVariantPath } from '../../variant/values.js';
import { statsTransformKey } from '../statistics.js';
import type {
  BoundPredicate, BoundValue, ExpressionBinding, Predicate, ValueExpression,
} from './types.js';
import {
  alignedType, combinedFieldIds, evaluateAs, expressionLiteralType,
} from './value-types.js';
import { functionResult } from './function-result.js';

type Expression<Type extends ValueExpression['type']> =
  Extract<ValueExpression, { type: Type }>;
type BindNestedPredicate = (predicate: Predicate) => BoundPredicate;
type UnaryTransform = 'identity' | 'year' | 'month' | 'day' | 'hour';

export type BindValue = (
  expression: ValueExpression,
  hint?: IcebergType,
) => BoundValue;

export function bindPair(
  bind: BindValue,
  left: ValueExpression,
  right: ValueExpression,
  hint?: IcebergType,
): [BoundValue, BoundValue] {
  if (
    left.type === 'literal' &&
    left['data-type'] === undefined &&
    (right.type !== 'literal' || right['data-type'] !== undefined)
  ) {
    const b = bind(right, hint);
    return [bind(left, b.type), b];
  }
  const a = bind(left, hint);
  const contextual = left.type !== 'literal' || left['data-type'] !== undefined;
  return [a, bind(right, contextual ? a.type : hint)];
}

function bindReference(
  schema: Schema,
  expression: Expression<'reference'>,
  binding: ExpressionBinding,
): BoundValue {
  const path =
    'id' in expression
      ? fieldPath(schema.fields, expression.id)
      : columnPath(schema.fields, expression.name, binding.caseSensitive);
  const field = path?.at(-1);
  if (!path || !field) {
    const reference = 'id' in expression ? expression.id : expression.name;
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown scan residual column ${reference}`,
    );
  }
  const fieldIds = new Set([field.id]);
  if (field.type === 'unknown') {
    return { type: field.type, fieldIds, evaluate: () => null };
  }
  return {
    type: field.type,
    fieldIds,
    evaluate: (row) => nestedValue(row, path),
    field: {
      id: field.id,
      nullableParent: path.slice(0, -1).some((parent) => !parent.required),
    },
    statsKey: statsTransformKey(field.id, field.type, 'identity'),
  };
}

function bindLiteral(
  expression: Expression<'literal'>,
  hint: IcebergType | undefined,
): BoundValue {
  const input = expression.value;
  const numeric = typeof input === 'number' || typeof input === 'bigint';
  const inferred = numeric && hint === 'int' ? undefined : hint;
  const type =
    expression['data-type'] ?? inferred ?? expressionLiteralType(input);
  if (expression['data-type'] !== undefined) {
    validateIcebergType(type);
  }
  if (input === undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid Iceberg expression literal value',
    );
  }
  const value = jsonDefault(type, input, 'expression literal');
  return { type, fieldIds: new Set<number>(), evaluate: () => value };
}

function bindVariantExtract(
  expression: Expression<'extract'>,
  bind: BindValue,
): BoundValue {
  const source = bind(expression.source);
  const path: unknown = expression.path;
  const type = expression['data-type'];
  if (source.type !== 'variant' || !hasBounds(type) || !isArray(path)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Variant extract requires a Variant, a field path, and a ' +
        'comparable primitive type',
    );
  }
  const names = [...path];
  if (
    !names.every(
      (name): name is string =>
        typeof name === 'string' && name.isWellFormed(),
    )
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Variant extract requires a Variant, a field path, and a ' +
        'comparable primitive type',
    );
  }
  return {
    type,
    fieldIds: source.fieldIds,
    evaluate: (row) => extractVariant(source.evaluate(row), names, type),
    ...(source.field && {
      variant: {
        id: source.field.id,
        path: normalizedVariantPath(names),
        members: names,
      },
    }),
  };
}

function bindConditional(
  expression: Expression<'apply'>,
  bind: BindValue,
  bindPredicate: BindNestedPredicate,
  hint: IcebergType | undefined,
  onFloatPromotion?: () => void,
): BoundValue {
  const [condition, whenTrue, whenFalse] = expression.arguments;
  if (
    expression.arguments.length !== 3 ||
    !condition ||
    !('op' in condition) ||
    !whenTrue ||
    !('type' in whenTrue) ||
    !whenFalse ||
    !('type' in whenFalse)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid function arguments for if_else',
    );
  }
  const test = bindPredicate(condition);
  const [yes, no] = bindPair(bind, whenTrue, whenFalse, hint);
  const type = alignedType(yes.type, no.type, onFloatPromotion);
  return {
    type,
    fieldIds: combinedFieldIds([test, yes, no]),
    evaluate: (row) =>
      evaluateAs(test.evaluate(row) === true ? yes : no, type, row),
  };
}

function bindSizedTransform(
  kind: 'bucket' | 'truncate',
  expression: Expression<'apply'>,
  bind: BindValue,
  hint: IcebergType | undefined,
): BoundValue {
  const [parameter, input] = expression.arguments;
  if (
    expression.arguments.length !== 2 ||
    !parameter ||
    !('type' in parameter) ||
    !input ||
    !('type' in input)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid function arguments for ${kind}`,
    );
  }
  const width = bind(parameter, 'int');
  if (width.type !== 'int') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${kind} width must have type int`,
    );
  }
  const source = bind(input, kind === 'truncate' ? hint : undefined);
  const type = transformType(`${kind}[1]`, source.type);
  const transform = (value: unknown): string | null => {
    if (value == null) {
      return null;
    }
    const size = int32(value, `${kind} width`);
    if (size <= 0) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `${kind} width must be positive`,
      );
    }
    return `${kind}[${size}]`;
  };
  const fixed =
    parameter.type === 'literal'
      ? transform(width.evaluate({}))
      : undefined;
  const statsKey =
    fixed &&
    source.field &&
    statsTransformKey(source.field.id, source.type, fixed);
  return {
    type,
    fieldIds: combinedFieldIds([width, source]),
    ...(statsKey && { statsKey }),
    evaluate: (row) => {
      const actual =
        fixed === undefined ? transform(width.evaluate(row)) : fixed;
      return actual === null
        ? null
        : applyTransform(actual, source.type, source.evaluate(row));
    },
  };
}

function bindCustomFunction(
  expression: Expression<'apply'>,
  binding: ExpressionBinding,
  bind: BindValue,
  bindPredicate: BindNestedPredicate,
  hint: IcebergType | undefined,
): BoundValue {
  if (!binding.resolveFunction) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported Iceberg function for local evaluation',
    );
  }
  const reference = expression.function;
  const args = expression.arguments.map((arg): BoundValue =>
    'op' in arg
      ? { ...bindPredicate(arg), type: 'boolean' }
      : bind(arg),
  );
  const resolved = binding.resolveFunction(
    reference,
    args.map((arg) => arg.type),
  );
  if (!resolved) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unresolved write-default function ${JSON.stringify(reference)}`,
    );
  }
  const { type, value } = functionResult(resolved.type, hint);
  return {
    type,
    fieldIds: combinedFieldIds(args),
    evaluate: (row) => {
      const result = resolved.evaluate(
        ...args.map((arg) => arg.evaluate(row)),
      );
      if (result === undefined) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'A write-default function must return a value',
        );
      }
      return value(result);
    },
  };
}

function bindUnaryTransform(
  kind: UnaryTransform,
  expression: Expression<'apply'>,
  bind: BindValue,
  hint: IcebergType | undefined,
): BoundValue {
  const [input] = expression.arguments;
  if (expression.arguments.length !== 1 || !input || !('type' in input)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid function arguments for ${kind}`,
    );
  }
  const source = bind(input, kind === 'identity' ? hint : undefined);
  const type = transformType(kind, source.type);
  return {
    type,
    fieldIds: source.fieldIds,
    evaluate: (row) =>
      applyTransform(kind, source.type, source.evaluate(row)),
    statsKey:
      source.field && statsTransformKey(source.field.id, source.type, kind),
  };
}

function bindApplication(
  expression: Expression<'apply'>,
  binding: ExpressionBinding,
  bind: BindValue,
  bindPredicate: BindNestedPredicate,
  hint: IcebergType | undefined,
): BoundValue {
  const reference = expression.function;
  const qualified =
    typeof reference === 'object' &&
    'catalog' in reference &&
    reference.catalog === 'iceberg_functions';
  const kind =
    !binding.resolveFunction ||
    qualified ||
    (binding.builtInAliases && typeof reference === 'string')
      ? builtInFunctionName(reference)
      : undefined;
  switch (kind) {
    case 'if_else':
      return bindConditional(
        expression, bind, bindPredicate, hint, binding.onFloatPromotion,
      );
    case 'bucket':
    case 'truncate':
      return bindSizedTransform(kind, expression, bind, hint);
    case 'identity':
    case 'year':
    case 'month':
    case 'day':
    case 'hour':
      return bindUnaryTransform(kind, expression, bind, hint);
    default:
      return bindCustomFunction(expression, binding, bind, bindPredicate, hint);
  }
}

export function valueBinder(
  schema: Schema,
  binding: ExpressionBinding,
  bindPredicate: BindNestedPredicate,
): BindValue {
  function bind(
    expression: ValueExpression,
    hint?: IcebergType,
  ): BoundValue {
    switch (expression.type) {
      case 'reference':
        return bindReference(schema, expression, binding);
      case 'literal':
        return bindLiteral(expression, hint);
      case 'extract':
        return bindVariantExtract(expression, bind);
      case 'apply':
        return bindApplication(expression, binding, bind, bindPredicate, hint);
    }
  }
  return bind;
}

export function checkedConstant(bound: BoundValue, label: string): unknown {
  const value = bound.evaluate({});
  if (value == null || Number.isNaN(value)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${label} cannot use a null or NaN literal`,
    );
  }
  return value;
}
