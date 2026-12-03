import { requiredValue } from '../required-value.js';
import { runtimeCodeGeneration } from '../runtime/codegen.js';
import { object } from '../metadata/schema/values.js';
import type { Row } from './index.js';

type RowSource = 'values' | 'columns' | 'readers';
type RowFactory = (source: unknown, row: number) => Row;

const factories = new Map<string, RowFactory | undefined>();

export function wideRowFactory(
  names: readonly string[],
  source: RowSource,
  indexes?: readonly number[],
): RowFactory | undefined {
  if (
    !runtimeCodeGeneration ||
    !names.length ||
    (names.length <= 4 && source === 'values') ||
    names.length > 64
  ) {
    return;
  }
  const key = JSON.stringify([source, names, indexes]);
  if (key.length > 8192) {
    return;
  }
  if (factories.has(key)) {
    return factories.get(key);
  }

  // Use literal keys for ordinary fields and a computed own property for
  // the prototype key.
  const properties = names.map((name, nameIndex) => {
    const read =
      'source[' + JSON.stringify(indexes?.[nameIndex] ?? nameIndex) + ']';
    let value: string;
    if (source === 'values') {
      value = read;
    } else if (source === 'columns') {
      value = read + '[row]';
    } else {
      value = read + '(row)';
    }
    const key = name === '__proto__' ? '["__proto__"]' : JSON.stringify(name);
    return key + ':' + value;
  });
  let factory: RowFactory | undefined;
  try {
    const make = new Function(
      'source',
      'row',
      'return {' + properties.join(',') + '};',
    );
    factory = (source, row) => object(make(source, row), 'projected row');
  } catch (error) {
    if (!(error instanceof EvalError)) {
      throw error;
    }
  }
  const first = factories.keys().next();
  if (factories.size === 64) {
    factories.delete(requiredValue(
      first.value,
      "wideRowFactory first.value value",
    ));
  }
  factories.set(key, factory);
  return factory;
}

export function rowTemplate(
  names: readonly string[],
): Record<string, undefined>;
export function rowTemplate(
  names: readonly string[],
  missing: null,
): Record<string, null>;
export function rowTemplate(
  names: readonly string[],
  missing?: null,
): Record<string, null | undefined> {
  return Object.fromEntries(
    names.map((name): readonly [string, null | undefined] => [name, missing]),
  );
}
