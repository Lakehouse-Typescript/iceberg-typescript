import { orcAttribute } from '../constants.js';
import { type OrcType, Stream, streamKey, OrcKind } from '../schema.js';
import { IcebergError } from '../../errors.js';
import {
  primitiveValue,
  formatUuid,
  floorDivide,
  dateToTimestamp,
} from '../../values/index.js';
import type { IcebergType, Field, Primitive } from '../../metadata/index.js';
import type { OrcReadProjection } from '../../io/read/projection.js';
import { fileFields, readFileValue } from '../../values/file-value.js';
import { mapValue, type MapEntry } from '../../values/map.js';
import { decimalParts } from '../../metadata/schema/schema.js';
import { asLong } from '../../metadata/schema/values.js';
import { orcTypeAt } from './file-tail.js';
import { orcCollectionSize } from '../read-limits.js';
import { OrcColumnStreams } from './column-streams.js';
import type { Row } from '../../rows/index.js';
import { recordBatches } from './record-batches.js';
import type { OrcRecordBatch } from './record-batches.js';
import type { OrcTail } from './file-tail.js';
import type { OrcStripeColumns } from './row-groups.js';
import { nanosecondsPerMicrosecond } from '../../units/time.js';

export const maximumEagerStripeRows = 10_000_000;
const sequentialBatchSize = 65_536;

export function* largeStripeBatches(
  tail: OrcTail,
  columns: OrcStripeColumns,
  streams: Map<number, Buffer>,
  fields: Field[],
  count: number,
  projection: OrcReadProjection,
): Generator<OrcRecordBatch, void, unknown> {
  const reader = new ColumnReader(
    tail, columns, streams, undefined, undefined, undefined, true,
  );
  // Each batch consumes its streams eagerly before advancing to the next.
  const { orcNativeColumns: _nativeColumns, ...options } = projection;
  for (let remaining = count; remaining > 0;) {
    const length = Math.min(remaining, sequentialBatchSize);
    const batch = reader.recordBatches(0, fields, length, options)();
    remaining -= length;
    if (!remaining) {
      reader.finish();
    }
    yield batch;
  }
}

export class ColumnReader {
  private readonly input: OrcColumnStreams;

  constructor(...args: ConstructorParameters<typeof OrcColumnStreams>) {
    this.input = new OrcColumnStreams(...args);
  }

  finish(): void {
    this.input.finish();
  }

  recordBatches(
    id: number,
    fields: Field[],
    count: number,
    projection: OrcReadProjection,
  ): (start?: number, end?: number) => OrcRecordBatch {
    return recordBatches(
      this.input,
      (column, type, rows, options) => this.column(column, type, rows, options),
      id,
      fields,
      count,
      projection,
    );
  }

  records(
    id: number,
    fields: Field[],
    count: number,
    projection: OrcReadProjection,
  ): Row[] {
    const records: Row[] = [];
    this.recordBatches(id, fields, count, projection)().readRows()(
      records,
      count,
    );
    return records;
  }

  private column(
    id: number,
    target: IcebergType,
    count: number,
    projection: OrcReadProjection,
  ): unknown[] {
    if (!count) {
      return [];
    }
    if (target === 'unknown') {
      return Array<null>(count).fill(null);
    }
    const presentKey = streamKey(id, Stream.Present);
    if (!this.input.streams.has(presentKey)) {
      return this.nonNull(id, target, count, projection);
    }
    const present = this.input.bits(id, Stream.Present, count);
    let nonNullCount = 0;
    for (const value of present) {
      if (value) {
        nonNullCount++;
      }
    }
    const values = this.nonNull(id, target, nonNullCount, projection);
    let index = 0;
    return present.map((nonNull) => (nonNull ? values[index++] : null));
  }

  private nested(
    id: number,
    type: OrcType,
    target: Exclude<IcebergType, Primitive>,
    count: number,
    projection: OrcReadProjection,
  ): unknown[] {
    const kind = type.kind;
    if (target.type === 'struct') {
      return this.records(id, target.fields, count, projection);
    }
    const lengths = this.input.lengths(id, count);
    const total = orcCollectionSize(lengths, this.input.tail.readLimits);
    if (target.type === 'list' && kind === OrcKind.List) {
      const child = type.children[0];
      if (
        child === undefined ||
        this.input.tail.types[child]?.fieldId !== target['element-id']
      ) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid ORC list element ID');
      }
      const elements = this.column(child, target.element, total, projection);
      if (
        target['element-required'] &&
        !this.input.isMasked(child) &&
        elements.some((value) => value == null)
      ) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Null required ORC list element',
        );
      }
      let offset = 0;
      return lengths.map((length) => {
        const output = elements.slice(offset, offset + length);
        offset += length;
        return output;
      });
    }
    if (target.type === 'map' && kind === OrcKind.Map) {
      const [key, value] = type.children;
      if (
        key === undefined ||
        value === undefined ||
        this.input.tail.types[key]?.fieldId !== target['key-id'] ||
        this.input.tail.types[value]?.fieldId !== target['value-id']
      ) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid ORC map field IDs');
      }
      const keys = this.column(key, target.key, total, projection);
      const values = this.column(value, target.value, total, projection);
      const maskedKey = this.input.isMasked(key);
      const maskedValue = this.input.isMasked(value);
      let offset = 0;
      return lengths.map((length) => {
        const entries: MapEntry[] = [];
        const seen = maskedKey ? new Set<unknown>() : undefined;
        for (const end = offset + length; offset < end; offset++) {
          const entryKey = keys[offset];
          const entryValue = values[offset];
          if (
            entryKey == null ||
            (entryValue == null && target['value-required'] && !maskedValue)
          ) {
            throw new IcebergError(
              'CORRUPT_DATA',
              'Null required ORC map entry',
            );
          }
          if (seen?.has(entryKey)) {
            throw new IcebergError(
              'CORRUPT_DATA',
              'Duplicate masked ORC map key',
            );
          }
          seen?.add(entryKey);
          entries.push([entryKey, entryValue]);
        }
        return mapValue(entries);
      });
    }
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Cannot read ORC kind ${kind} as ${target.type}`,
    );
  }

  private nonNull(
    id: number,
    target: IcebergType,
    count: number,
    projection: OrcReadProjection,
  ): unknown[] {
    if (count === 0) {
      return [];
    }
    const type = orcTypeAt(this.input.tail.types, id);
    const kind = type.kind;
    if (target === 'file') {
      if (
        kind !== OrcKind.Struct ||
        type.attrs.get(orcAttribute.structType) !== 'FILE' ||
        type.fieldId === undefined
      ) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Expected an ORC FILE struct with an Iceberg field ID',
        );
      }
      return this.records(id, fileFields(type.fieldId), count, projection).map(
        (value) => readFileValue(
          value, projection.tableLocation, projection.retainFileUris,
        ),
      );
    }
    if (typeof target !== 'string') {
      return this.nested(id, type, target, count, projection);
    }
    if (
      target === 'variant' &&
      kind === OrcKind.Struct &&
      type.attrs.get(orcAttribute.structType) === 'VARIANT'
    ) {
      const meta = type.children[type.names.indexOf('metadata')];
      const data = type.children[type.names.indexOf('value')];
      if (meta === undefined || data === undefined) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid ORC Variant fields');
      }
      const metadata = this.input.bytes(meta, count);
      const values = this.input.bytes(data, count);
      return values.map((value, i) => ({ metadata: metadata[i], value }));
    }
    if (
      target === 'int' &&
      (kind === OrcKind.Byte || kind === OrcKind.Short || kind === OrcKind.Int)
    ) {
      const raw = this.input.primitive(id, kind, count);
      for (const value of raw) {
        if (value !== (value | 0)) {
          return raw.map((value) => primitiveValue(target, value));
        }
      }
      return raw;
    }
    if (
      target === 'string' &&
      (kind === OrcKind.String ||
        kind === OrcKind.Char ||
        kind === OrcKind.Varchar)
    ) {
      return this.input.strings(id, count);
    }
    if (target === 'uuid' && kind === OrcKind.Binary) {
      return this.input.bytes(id, count).map(formatUuid);
    }
    return this.convertPrimitive(id, kind, target, count);
  }

  private convertPrimitive(
    id: number,
    kind: OrcKind,
    target: Primitive,
    count: number,
  ): unknown[] {
    const decimal = decimalParts(target);
    if (decimal && kind !== OrcKind.Decimal) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Cannot read a non-decimal ORC column as a decimal',
      );
    }
    if (decimal && decimal[0] - decimal[1] > 38) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'ORC decimal physical precision cannot exceed 38',
      );
    }
    if (kind === OrcKind.Timestamp || kind === OrcKind.TimestampInstant) {
      if (!target.startsWith('timestamp')) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Cannot read an ORC timestamp as ${target}`,
        );
      }
      return this.input.primitive(id, kind, count).map((value) =>
        asLong(
          target.endsWith('_ns')
            ? value
            : floorDivide(value, nanosecondsPerMicrosecond),
          target,
        ),
      );
    }
    if (
      (target === 'timestamp' || target === 'timestamp_ns') &&
      kind === OrcKind.Date
    ) {
      return this.input.primitive(id, kind, count).map((value) =>
        dateToTimestamp(value, target),
      );
    }
    return this.input.primitive(id, kind, count).map((value) =>
      primitiveValue(target, value),
    );
  }
}
