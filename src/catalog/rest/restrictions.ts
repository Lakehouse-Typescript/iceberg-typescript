import { requiredValue } from '../../required-value.js';
import { catalogError } from '../errors.js';
import { createHash, randomBytes } from 'node:crypto';
import {
  array,
  decimalParts,
  fixedSize,
  integer,
  MAX_USER_FIELD_ID,
  object,
  string,
} from '../../metadata/index.js';
import type { IcebergType, Schema } from '../../metadata/index.js';
import { encodeSingleValue } from '../../metrics/index.js';
import { bindPredicate } from '../../predicate/index.js';
import type { ScanFunctionResolver } from '../../scan/planning/index.js';
import { parseRestPredicate } from '../../expression-json/decode.js';
import type { ScanReadRestrictions } from '../../scan/tasks/processing.js';
import {
  canonicalTemporalLiteral,
  dateToTimestamp,
  formatDecimal,
  isTemporalLiteralType,
  parseDate,
} from '../../values/index.js';
import { mapEntries, mapValue } from '../../values/map.js';
import { emptyVariantObject } from '../../variant/index.js';

import {
  emptyReadRestrictions, projections, rowFilter,
} from './catalog/restriction-shape.js';

export { emptyReadRestrictions } from './catalog/restriction-shape.js';

const actions = {
  'mask-alphanum': true,
  'mask-to-fixed-value': true,
  'replace-with-null': true,
  'show-first-4': true,
  'show-last-4': true,
  'truncate-to-year': true,
  'truncate-to-month': true,
  'sha-256-global': true,
  'sha-256-query-local': true,
};
type Action = keyof typeof actions;
type Mask = (value: unknown) => unknown;

function isAction(value: string): value is Action {
  return Object.hasOwn(actions, value);
}

function redact(character: string): string {
  if ('(),.-@'.includes(character)) {
    return character;
  }
  return /^[0-9]$/.test(character) ? 'n' : 'x';
}

function fixedValue(type: IcebergType): unknown {
  if (typeof type !== 'string') {
    if (type.type === 'map') {
      return new Map();
    }
    if (type.type === 'list') {
      return [];
    }
    return Object.fromEntries(
      type.fields.map((field) => [field.name, fixedValue(field.type)]),
    );
  }
  switch (type) {
    case 'boolean':
      return false;
    case 'string':
      return 'XXXXXXXX';
    case 'int':
    case 'date':
    case 'float':
    case 'double':
      return 0;
    case 'long':
    case 'time':
    case 'timestamp':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns':
      return 0n;
    case 'uuid':
      return '00000000-0000-0000-0000-000000000000';
    case 'binary':
      return new Uint8Array(0);
    case 'variant':
      return emptyVariantObject();
  }
  const decimal = decimalParts(type);
  if (decimal) {
    return formatDecimal(0n, decimal[1]);
  }
  const width = fixedSize(type);
  if (width !== undefined) {
    return new Uint8Array(width);
  }
  throw catalogError(
    'UNSUPPORTED_FEATURE',
    `No fixed mask value for ${type}`,
  );
}

function compileMask(
  action: Action,
  type: IcebergType,
  required: boolean,
  querySalt: () => Uint8Array,
): Mask {
  switch (action) {
    case 'replace-with-null':
      if (required) {
        throw catalogError(
          'INVALID_RESPONSE',
          'Cannot replace a required field with null',
        );
      }
      return () => null;
    case 'mask-to-fixed-value': {
      const value = fixedValue(type);
      return typeof value === 'object'
        ? () => structuredClone(value)
        : () => value;
    }
    case 'mask-alphanum':
    case 'show-first-4':
    case 'show-last-4':
      if (type !== 'string') {
        break;
      }
      return (value) => {
        if (value == null) {
          return null;
        }
        const characters = Array.from(string(value, 'masked string'));
        return characters
          .map((character, index) =>
            (action === 'show-first-4' && index < 4) ||
            (action === 'show-last-4' && index >= characters.length - 4)
              ? character
              : redact(character),
          )
          .join('');
      };
    case 'truncate-to-year':
    case 'truncate-to-month':
      if (!isTemporalLiteralType(type) || type === 'time') {
        break;
      }
      return (value) => {
        if (value == null) {
          return null;
        }
        const parts = requiredValue(
          /^([+-]?\d+)-(\d\d)-/.exec(
          canonicalTemporalLiteral(type, value),
          ),
          "compileMask lookup result",
        );
        const year = requiredValue(parts[1], "compileMask parts element");
        const month = requiredValue(parts[2], "compileMask parts element");
        const days = parseDate(
          `${year}-${action === 'truncate-to-year' ? '01' : month}-01`,
        );
        return type === 'date'
          ? days
          : dateToTimestamp(
              days,
              type.endsWith('_ns') ? 'timestamp_ns' : 'timestamp',
            );
      };
    case 'sha-256-global':
    case 'sha-256-query-local': {
      if (
        type !== 'string' &&
        type !== 'binary' &&
        type !== 'int' &&
        type !== 'long'
      ) {
        break;
      }
      const queryLocal = action === 'sha-256-query-local';
      return (value) => {
        if (value == null) {
          return null;
        }
        const hash = createHash('sha256');
        if (queryLocal) {
          hash.update(querySalt());
        }
        const digest = hash.update(encodeSingleValue(type, value)).digest();
        switch (type) {
          case 'string':
            return digest.toString('hex');
          case 'int':
            return digest.readInt32LE(0);
          case 'long':
            return digest.readBigInt64LE(0);
          case 'binary':
            return digest;
        }
      };
    }
  }
  throw catalogError(
    'INVALID_RESPONSE',
    `Mask ${action} is incompatible with ${typeof type === 'string' ? type
      : type.type}`,
  );
}

function buildProjection(
  schema: Schema,
  rules: ReadonlyMap<number, Action>,
): Mask | undefined {
  let salt: Uint8Array | undefined;
  const fieldIds = new Set<number>();
  const querySalt = (): Uint8Array => (salt ??= randomBytes(16));
  const visit = (
    type: IcebergType,
    id: number | undefined,
    required: boolean,
    insideKey: boolean,
    ancestorMasked: boolean,
  ): Mask | undefined => {
    if (id !== undefined) {
      fieldIds.add(id);
    }
    const action = id === undefined ? undefined : rules.get(id);
    if (action && insideKey) {
      throw catalogError(
        'INVALID_RESPONSE',
        'A read restriction cannot mask a map key',
      );
    }
    if (action && ancestorMasked) {
      throw catalogError(
        'INVALID_RESPONSE',
        'A read restriction cannot mask both a field and its descendant',
      );
    }
    const masked = ancestorMasked || action !== undefined;
    let nested: Mask | undefined;
    if (typeof type !== 'string') {
      switch (type.type) {
        case 'struct': {
          const fields = new Map<string, Mask>();
          for (const field of type.fields) {
            const mask = visit(
              field.type,
              field.id,
              field.required,
              insideKey,
              masked,
            );
            if (mask) {
              fields.set(field.name, mask);
            }
          }
          if (fields.size) {
            nested = (value) =>
              value == null
                ? value
                : Object.fromEntries(
                    Object.entries(object(value, 'masked struct')).map(
                      ([name, child]) => {
                        const mask = fields.get(name);
                        return [name, mask ? mask(child) : child];
                      },
                    ),
                  );
          }
          break;
        }
        case 'list': {
          const element = visit(
            type.element,
            type['element-id'],
            type['element-required'],
            insideKey,
            masked,
          );
          if (element) {
            nested = (value) =>
              value == null ? value : array(value, 'masked list').map(element);
          }
          break;
        }
        case 'map': {
          visit(type.key, type['key-id'], true, true, masked);
          const item = visit(
            type.value,
            type['value-id'],
            type['value-required'],
            insideKey,
            masked,
          );
          if (item) {
            nested = (value) => {
              if (value == null) {
                return value;
              }
              const entries = mapEntries(value);
              if (!entries) {
                throw catalogError(
                  'CORRUPT_DATA',
                  'Expected map for masked field',
                );
              }
              return mapValue(
                Array.from(entries, ([key, child]) => [key, item(child)]),
              );
            };
          }
          break;
        }
      }
    }
    return action ? compileMask(action, type, required, querySalt) : nested;
  };
  const projection = visit(schema, undefined, true, false, false);
  for (const id of rules.keys()) {
    if (!fieldIds.has(id)) {
      throw catalogError(
        'INVALID_RESPONSE', `Unknown restricted field ID ${id}`,
      );
    }
  }
  return projection;
}

export function bindReadRestrictions(
  schema: Schema,
  value: unknown,
  functions?: ScanFunctionResolver,
): ScanReadRestrictions | undefined {
  if (emptyReadRestrictions(value)) {
    return;
  }
  try {
    const restrictions = object(value, 'read restrictions');
    if (
      Object.keys(restrictions).some(
        (key) => key !== rowFilter && key !== projections,
      )
    ) {
      throw catalogError('INVALID_RESPONSE', 'Unknown read restriction');
    }
    const rules = new Map<number, Action>();
    const columns = restrictions[projections];
    for (const raw of columns === undefined
      ? []
      : array(columns, 'required column projections')) {
      const item = object(raw, 'required column projection');
      const id = integer(item['field-id'], 'restricted field ID');
      if (id < 1 || id > MAX_USER_FIELD_ID || rules.has(id)) {
        throw catalogError(
          'INVALID_RESPONSE',
          `Invalid or duplicate restricted field ID ${id}`,
        );
      }
      const action = string(item.action, 'read restriction action');
      if (!isAction(action)) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          `Unsupported read restriction action ${action}`,
        );
      }
      rules.set(id, action);
    }
    const transform = buildProjection(schema, rules);
    const expression = restrictions[rowFilter];
    const filter =
      expression == null || expression === true
        ? undefined
        : bindPredicate(
            schema,
            parseRestPredicate(
              schema,
              expression,
              true,
              false,
              true,
              functions !== undefined,
            ),
            true,
            true,
            functions,
          );
    return {
      fieldIds: filter?.fieldIds ?? new Set<number>(),
      accepts: (row) => !filter || filter.evaluate(row) === true,
      project: (row) =>
        transform ? object(transform(row), 'masked row') : row,
    };
  } catch (cause) {
    throw catalogError(
      'INVALID_RESPONSE',
      'Cannot apply server-defined read restrictions', { cause },
    );
  }
}
