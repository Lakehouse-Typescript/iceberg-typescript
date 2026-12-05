import { requiredValue } from '../../required-value.js';
import { readInt } from '../container/wire-cursor.js';
import type { Decoder, WireCursor } from '../container/wire-cursor.js';
import { object } from '../../metadata/schema/values.js';
import { runtimeCodeGeneration } from '../../runtime/codegen.js';

export type AvroRowReader<Cursor extends WireCursor = WireCursor> =
  (source: Cursor) => Record<string, unknown>;
export type AvroRecordReuseSlot = 'outerRecord' | 'innerRecord';
type AvroRowBuilder = <Cursor extends WireCursor>(
  readers: readonly ((source: Cursor) => unknown)[],
) => AvroRowReader<Cursor>;
const rowBuilders = new Map<string, AvroRowBuilder | undefined>();

export function bindRowReader<Cursor extends WireCursor>(
  names: readonly string[],
  plan: readonly {
    index: number | undefined; read: (source: Cursor) => unknown;
  }[],
  reuse?: AvroRecordReuseSlot,
): AvroRowReader<Cursor> | undefined {
  if (!runtimeCodeGeneration) {
    return;
  }
  if (plan.filter(({ index }) => index !== undefined).length !== names.length) {
    return;
  }
  const key = JSON.stringify([
    reuse,
    names,
    plan.map(({ index, read }) => [index, read === readInt]),
  ]);
  if (key.length > 8192) {
    return;
  }
  if (!rowBuilders.has(key)) {
    const bindings: string[] = [];
    const reads: string[] = [];
    for (const [i, { index, read }] of plan.entries()) {
      if (read !== readInt) {
        bindings.push('const read' + i + ' = readers[' + i + '];');
      }
      const call =
        read === readInt ? 'source.int();' : 'read' + i + '(source);';
      reads.push(
        index === undefined ? call : 'const value' + index + ' = ' + call,
      );
    }
    // Read in wire order and then create the record in projection order.
    const properties = names.map((name) => '[' + JSON.stringify(name) + ']');
    const row = reuse === undefined
      ? 'return {' + properties.map(
        (property, index) => property + ':value' + index,
      ).join(',') + '};'
      : 'const row = source.' + reuse + ' ??= {' +
        properties.map((property) => property + ':undefined').join(',') + '};' +
        properties.map((property, index) =>
          'row' + property + '=value' + index + ';',
        ).join('') + 'return row;';
    let builder: AvroRowBuilder | undefined;
    try {
      const generate = new Function(
        'readers',
        bindings.join('') + 'return source => {' + reads.join('') + row + '};',
      );
      builder = <ReaderCursor extends WireCursor>(
        readers: readonly ((source: ReaderCursor) => unknown)[],
      ) => {
        const generatedReader: unknown = generate(readers);
        if (typeof generatedReader !== 'function') {
          throw new TypeError('Avro row-reader generator returned no function');
        }
        return (source) => object(generatedReader(source), 'Avro row');
      };
    } catch (error) {
      if (!(error instanceof EvalError)) {
        throw error;
      }
    }
    const first = rowBuilders.keys().next();
    if (rowBuilders.size === 64) {
      rowBuilders.delete(requiredValue(
        first.value,
        'oldest cached Avro row-reader key',
      ));
    }
    rowBuilders.set(key, builder);
  }
  return rowBuilders.get(key)?.(plan.map(({ read }) => read));
}

export type AvroRecordSkip = (source: WireCursor) => void;
type AvroSkipFactory = (readers: readonly Decoder[]) => AvroRecordSkip;
const skipFactories = new Map<number, AvroSkipFactory | undefined>();

export function bindRecordSkip(readers: readonly Decoder[]): AvroRecordSkip {
  const length = readers.length;
  if (runtimeCodeGeneration && length <= 64 && !skipFactories.has(length)) {
    const bindings = readers.map(
      (_, index) => 'const skip' + index + ' = readers[' + index + '];',
    );
    const calls = readers.map((_, index) => 'skip' + index + '(source);');
    let factory: AvroSkipFactory | undefined;
    try {
      // Bind the checked wire operations so rejected rows avoid a loop over
      // polymorphic readers.
      const build = new Function(
        'readers',
        bindings.join('') + 'return source => {' + calls.join('') + '};',
      );
      factory = (operations) => {
        const generatedSkip: unknown = build(operations);
        if (typeof generatedSkip !== 'function') {
          throw new TypeError('Avro skip generator returned no function');
        }
        return (source) => {
          generatedSkip(source);
        };
      };
    } catch (error) {
      if (!(error instanceof EvalError)) {
        throw error;
      }
    }
    skipFactories.set(length, factory);
  }
  return (
    skipFactories.get(length)?.(readers) ??
    ((source) => {
      for (const skip of readers) {
        skip(source);
      }
    })
  );
}
