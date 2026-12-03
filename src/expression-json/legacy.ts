import { IcebergError } from '../errors.js';
import { jsonDefault } from '../metadata/schema/field-values.js';
import { columnPath, fieldPath } from '../metadata/schema/fields.js';
import { integer, object, string } from '../metadata/schema/values.js';
import type { IcebergType, Schema } from '../metadata/index.js';
import type { Predicate } from '../predicate/index.js';
import { transformType } from '../values/index.js';
import { parseLiteral, parseLiterals } from './literals.js';
import type { LiteralExpression } from '../predicate/expression/types.js';
import { setPredicate, type PredicateSyntax } from './operators.js';

function legacyTerm(
  schema: Schema,
  raw: unknown,
  caseSensitive: boolean,
): { column: string[]; type: IcebergType; transform?: string } {
  if (typeof raw === 'object' && raw !== null) {
    const term = object(raw, 'legacy scan residual term');
    if (term.type === 'transform') {
      const child = legacyTerm(schema, term.term, caseSensitive);
      const field = columnPath(schema.fields, child.column)?.at(-1);
      if (!field) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          `Unknown scan residual column ${child.column.join('.')}`,
        );
      }
      const transform = string(
        term.transform,
        'legacy scan residual transform',
      );
      return {
        column: child.column,
        type: transformType(transform, field.type),
        transform,
      };
    }
    if (term.type !== 'reference') {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Unsupported scan residual term',
      );
    }
    raw =
      term.id === undefined
        ? (term.term ?? term.name)
        : integer(term.id, 'scan residual field ID');
  }
  const reference =
    typeof raw === 'number' ? raw : string(raw, 'scan residual reference name');
  const path =
    typeof reference === 'number'
      ? fieldPath(schema.fields, reference)
      : columnPath(schema.fields, reference, caseSensitive);
  const field = path?.at(-1);
  if (!path || !field) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      `Unknown scan residual column ${reference}`,
    );
  }
  return { column: path.map((part) => part.name), type: field.type };
}

export function parseLegacyPredicate(
  schema: Schema,
  expression: Record<string, unknown>,
  { type, comparison, prefix, special, set }: PredicateSyntax,
  caseSensitive: boolean,
): Predicate | undefined {
  const keys = [
    'type',
    'term',
    ...(special ? [] : [set ? 'values' : 'value']),
  ];
  if (Object.keys(expression).some((key) => !keys.includes(key))) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Invalid legacy scan residual operands',
    );
  }
  const { type: resultType, ...term } = legacyTerm(
    schema,
    expression.term,
    caseSensitive,
  );
  const literal = (raw: LiteralExpression) =>
    jsonDefault(resultType, raw.value);
  if (special) {
    return { op: special, ...term };
  }
  if (set) {
    return setPredicate(type, {
      op: 'in',
      ...term,
      values: parseLiterals(expression.values).map(literal),
    });
  }
  if (prefix) {
    return {
      op: prefix,
      ...term,
      value: string(
        literal(parseLiteral(expression.value)),
        'scan residual prefix',
      ),
    };
  }
  if (comparison) {
    return {
      op: comparison,
      ...term,
      value: literal(parseLiteral(expression.value)),
    };
  }
}
