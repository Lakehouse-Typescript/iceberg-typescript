import type { Row } from '../rows/index.js';
import { IcebergError } from '../errors.js';
import {
  defaultPromotion,
  jsonDefault,
} from '../metadata/schema/field-values.js';
import { isArray, isRecord } from '../metadata/index.js';
import type { IcebergType, Schema, StructType } from '../metadata/index.js';
import { bindConstantValue } from '../predicate/index.js';
import type { WriteDefaultFunctionResolver } from '../predicate/index.js';
import { parseStoredValueExpression } from '../expression-json/decode.js';
import { isStoredValueExpression } from './stored-expression.js';
import { copyWriteRow } from '../write/rows/copy.js';
import { mapEntries, mapValue, type MapEntry } from '../values/map.js';
import { checkMapKeys } from '../values/map-write.js';
import { microsecondsPerMillisecond } from '../units/time.js';

interface PrepareValue {
  type: IcebergType;
  fill(value: unknown): unknown;
}

type EvaluateDefault = Parameters<typeof jsonDefault>[4];

function prepareType(
  type: IcebergType,
  evaluate: NonNullable<EvaluateDefault>,
): PrepareValue | undefined {
  if (typeof type === 'string') {
    return;
  }
  if (type.type === 'struct') {
    const fields: StructType['fields'] = [];
    const fill: ((record: Row) => void)[] = [];
    for (const field of type.fields) {
      const child = prepareType(field.type, evaluate);
      const raw = field['write-default'];
      if (!child && (!isStoredValueExpression(raw) || raw.type !== 'apply')) {
        fields.push(field);
        continue;
      }
      const fileField = { ...field, type: child?.type ?? field.type };
      delete fileField['write-default'];
      fields.push(fileField);
      fill.push((record) => {
        const { name, required } = field;
        if (Object.hasOwn(record, name)) {
          if (child && record[name] != null) {
            record[name] = child.fill(record[name]);
          }
        } else if (raw !== undefined) {
          const value = jsonDefault(
            field.type,
            raw,
            'write-default',
            false,
            evaluate,
          );
          if (required && value === null) {
            throw new IcebergError(
              'INVALID_ARGUMENT',
              `Required field ${name} cannot have a null write-default`,
            );
          }
          Object.defineProperty(record, name, {
            value,
            writable: true,
            enumerable: true,
            configurable: true,
          });
        }
      });
    }
    if (fill.length) {
      return {
        type: { ...type, fields },
        fill(value) {
          if (isRecord(value)) {
            for (const setter of fill) {
              setter(value);
            }
          }
          return value;
        },
      };
    }
    return;
  }
  if (type.type === 'list') {
    const element = prepareType(type.element, evaluate);
    if (element) {
      return {
        type: { ...type, element: element.type },
        fill: (value) => (isArray(value) ? value.map(element.fill) : value),
      };
    }
    return;
  }
  const key = prepareType(type.key, evaluate);
  const item = prepareType(type.value, evaluate);
  if (key || item) {
    return {
      type: {
        ...type,
        key: key?.type ?? type.key,
        value: item?.type ?? type.value,
      },
      fill(value) {
        const entries = mapEntries(value) ??
          (type.key === 'string' && isRecord(value)
            ? Object.entries(value) : undefined);
        if (!entries) {
          return value;
        }
        const filled = Array.from(entries, ([name, entry]): MapEntry => [
          key ? key.fill(name) : name,
          item ? item.fill(entry) : entry,
        ]);
        checkMapKeys(filled, key?.type ?? type.key);
        return mapValue(filled);
      },
    };
  }
}

export function prepareWriteDefaults(
  schema: Schema,
  resolve: WriteDefaultFunctionResolver | undefined,
  nowMs: number,
):
  | {
      schema: Schema;
      fill(row: Row): Row;
    }
  | undefined {
  const resolved = new WeakMap<
    Row,
    Map<IcebergType, () => unknown>
  >();
  const resolveFunction: WriteDefaultFunctionResolver = (reference, args) => {
    if (
      typeof reference === 'object' &&
      'catalog' in reference &&
      reference.catalog === 'sql_functions' &&
      reference.identifier.length === 1 &&
      reference.identifier[0]?.toLowerCase() === 'current_timestamp'
    ) {
      if (args.length !== 0) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'current_timestamp takes no arguments',
        );
      }
      return {
        type: 'timestamptz',
        evaluate: () => BigInt(nowMs) * microsecondsPerMillisecond,
      };
    }
    return resolve?.(reference, args);
  };
  const plan = prepareType(schema, (expression, target) => {
    let types = resolved.get(expression);
    if (!types) {
      resolved.set(expression, (types = new Map()));
    }
    let evaluate = types.get(target);
    if (!evaluate) {
      const bound = bindConstantValue(
        schema,
        parseStoredValueExpression(schema, expression),
        resolveFunction,
        target,
      );
      const promote = defaultPromotion(bound.type, target);
      evaluate = () => promote(bound.evaluate());
      types.set(target, evaluate);
    }
    return evaluate();
  });
  if (plan && typeof plan.type !== 'string' && plan.type.type === 'struct') {
    return {
      schema: { ...schema, fields: plan.type.fields },
      fill(row) {
        const owned = copyWriteRow(row);
        plan.fill(owned);
        return owned;
      },
    };
  }
}
