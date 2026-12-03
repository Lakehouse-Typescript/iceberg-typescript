import { IcebergError } from '../errors.js';
import {
  builtInFunctionName, parseFunctionReference, type FunctionReference,
} from '../expressions/function.js';
import { columnPath } from '../metadata/schema/fields.js';
import {
  array, integer, isRecord, object, string,
} from '../metadata/schema/values.js';
import type { Schema } from '../metadata/index.js';
import type { Predicate, ValueExpression } from '../predicate/index.js';
import { isStoredPredicate } from '../expressions/stored-expression.js';
import { parseLegacyPredicate } from './legacy.js';
import { parseLiteral, parseLiterals, typedWireLiteral } from './literals.js';
import {
  predicateSyntax, setPredicate, type PredicateSyntax,
} from './operators.js';

interface DecodeOptions {
  requireFieldId: boolean;
  stored: boolean;
  caseSensitive: boolean;
  allowExternal: boolean;
}

function parseReference(
  schema: Schema,
  value: Record<string, unknown>,
  { requireFieldId, caseSensitive }: DecodeOptions,
): ValueExpression {
  if (Object.keys(value).length === 2 && Object.hasOwn(value, 'id')) {
    return {
      type: 'reference',
      id: integer(value.id, 'scan residual field ID'),
    };
  }
  if (requireFieldId) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Required row filter references must use field IDs',
    );
  }
  if (Object.keys(value).length === 2 && Object.hasOwn(value, 'name')) {
    const name = string(value.name, 'scan residual reference name');
    if (caseSensitive) {
      return { type: 'reference', name };
    }
    const field = columnPath(schema.fields, name, false)?.at(-1);
    if (!field) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        `Unknown scan residual column ${name}`,
      );
    }
    return { type: 'reference', id: field.id };
  }
  throw new IcebergError(
    'INVALID_RESPONSE',
    'Invalid scan residual reference',
  );
}

function parseApplication(
  schema: Schema,
  value: Record<string, unknown>,
  options: DecodeOptions,
): ValueExpression {
  if (
    Object.keys(value).some(
      (key) => !['type', 'function', 'arguments'].includes(key),
    )
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported scan residual term',
    );
  }
  const ref = parseFunctionReference(value.function);
  const args = array(value.arguments, 'scan residual function arguments');
  const name = builtInFunctionName(ref);
  const input = (arg: unknown) => parseValue(schema, arg, options);
  const predicate = (arg: unknown) => parsePredicate(schema, arg, options);
  const builtIn =
    typeof ref === 'object' &&
    'catalog' in ref &&
    ref.catalog === 'iceberg_functions';
  if (options.stored || (options.allowExternal && !builtIn)) {
    const conditional = builtIn && name === 'if_else';
    return {
      type: 'apply',
      function: ref,
      arguments: args.map((arg, index) =>
        (conditional && index === 0) || isStoredPredicate(arg)
          ? predicate(arg)
          : input(arg),
      ),
    };
  }
  if (!builtIn) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported scan residual term; function execution requires ' +
        'an Iceberg built-in',
    );
  }
  return parseBuiltIn(ref, name, args, input, predicate);
}

function parseBuiltIn(
  ref: FunctionReference,
  name: string | undefined,
  args: readonly unknown[],
  input: (arg: unknown) => ValueExpression,
  predicate: (arg: unknown) => Predicate,
): ValueExpression {
  if (
    args.length === 1 &&
    (name === 'identity' ||
      name === 'year' ||
      name === 'month' ||
      name === 'day' ||
      name === 'hour')
  ) {
    return { type: 'apply', function: ref, arguments: [input(args[0])] };
  }
  if (args.length === 2 && (name === 'bucket' || name === 'truncate')) {
    return {
      type: 'apply',
      function: ref,
      arguments: [input(args[0]), input(args[1])],
    };
  }
  if (args.length === 3 && name === 'if_else') {
    return {
      type: 'apply',
      function: ref,
      arguments: [predicate(args[0]), input(args[1]), input(args[2])],
    };
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    'Unsupported scan residual term or function arguments',
  );
}

function parseValue(
  schema: Schema,
  raw: unknown,
  options: DecodeOptions,
): ValueExpression {
  if (isRecord(raw)) {
    const value = object(raw, 'scan residual value expression');
    if (value.type === 'reference') {
      return parseReference(schema, value, options);
    }
    if (value.type === 'apply') {
      return parseApplication(schema, value, options);
    }
  }
  return typedWireLiteral(parseLiteral(raw));
}

export function parseStoredValueExpression(
  schema: Schema,
  raw: unknown,
): ValueExpression {
  return parseValue(schema, raw, {
    requireFieldId: true, stored: true, caseSensitive: true,
    allowExternal: false,
  });
}

function parseCurrentPredicate(
  schema: Schema,
  expression: Record<string, unknown>,
  { type, comparison, prefix, special, set }: PredicateSyntax,
  options: DecodeOptions,
): Predicate | undefined {
  const input = (raw: unknown) => parseValue(schema, raw, options);
  const op = comparison ?? prefix;
  const keys = op
    ? ['type', 'left', 'right']
    : ['type', 'child', ...(set ? ['values'] : [])];
  if (Object.keys(expression).some((key) => !keys.includes(key))) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Invalid scan residual operands',
    );
  }
  if (op) {
    return {
      op,
      left: input(expression.left),
      right: input(expression.right),
    };
  }
  if (special || set) {
    const child = input(expression.child);
    if (special) {
      return { op: special, child };
    }
    return setPredicate(type, {
      op: 'in',
      child,
      values: parseLiterals(expression.values).map(typedWireLiteral),
    });
  }
}

function constantPredicate(value: boolean): Predicate {
  return { op: value ? 'and' : 'or', predicates: [] };
}

function parsePredicate(
  schema: Schema,
  value: unknown,
  options: DecodeOptions,
): Predicate {
  if (typeof value === 'boolean') {
    return constantPredicate(value);
  }
  const expression = object(value, 'scan residual');
  const type = string(expression.type, 'scan residual type');
  if (type === 'true' || type === 'false') {
    return constantPredicate(type === 'true');
  }
  if (
    !options.requireFieldId &&
    type === 'literal' &&
    typeof expression.value === 'boolean'
  ) {
    return constantPredicate(expression.value);
  }
  if (type === 'and' || type === 'or') {
    return {
      op: type,
      predicates: [
        parsePredicate(schema, expression.left, options),
        parsePredicate(schema, expression.right, options),
      ],
    };
  }
  if (type === 'not') {
    return {
      op: 'not',
      predicate: parsePredicate(schema, expression.child, options),
    };
  }
  const legacy =
    Object.hasOwn(expression, 'term') || Object.hasOwn(expression, 'value');
  if (options.requireFieldId && legacy) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Required row filter references must use field IDs',
    );
  }
  const syntax = predicateSyntax(type);
  const parsed = legacy
    ? parseLegacyPredicate(schema, expression, syntax, options.caseSensitive)
    : parseCurrentPredicate(schema, expression, syntax, options);
  if (parsed) {
    return parsed;
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Unsupported scan residual ${type}`,
  );
}

export function parseRestPredicate(
  schema: Schema,
  value: unknown,
  requireFieldId = false,
  stored = false,
  caseSensitive = true,
  allowExternal = false,
): Predicate {
  return parsePredicate(schema, value, {
    requireFieldId, stored, caseSensitive, allowExternal,
  });
}
