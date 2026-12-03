import { requiredValue } from '../../required-value.js';
import { manifestField, manifestMetricFields, type MetricField }
  from '../wire.js';
import type {
  AvroHeader,
  AvroRecordDecoder,
  AvroArrayCursor,
} from '../../avro/container/index.js';
import { readAvroCollection } from '../../avro/schema/type.js';
import { integer, isArray, object } from '../../metadata/schema/values.js';
import { IcebergError } from '../../errors.js';
import {
  compileAvroArrayProjection,
  compile,
} from '../../avro/container/index.js';
import type {
  AvroField,
  AvroNode,
  AvroSchema,
  avroNodeResolver,
} from '../../avro/schema/index.js';
import { avroRecordFieldIndex } from '../../avro/records/schema.js';
import { binary } from '../../values/index.js';
import { nonnegative } from '../field-validation.js';
import type { ContentFileDescriptor } from '../model.js';
import {
  MetricPatterns, MetricTemplate, metricProperty, rememberMetrics,
} from './metric-templates.js';
import type { MetricValue, PendingMetrics } from './metric-templates.js';

const initialFieldMarkCapacity = 1_024;

const metricFieldIds = new Set(manifestMetricFields.map((metric) => metric[2]));
const manifestDecoders = new WeakMap<
  AvroHeader['type'],
  AvroRecordDecoder | null
>();
const projectedManifestDecoders = new WeakMap<
  Exclude<AvroSchema, string>,
  Map<string, AvroRecordDecoder | null>
>();

const emptyProjectedMetric = Symbol('empty projected metric');
// Private cache entries only need to record that a metric was present.
const compactEmptyMetric = new Map<number, never>();
export const invalidIntBound = Symbol('non-int manifest bound');
const noMetricFields: ReadonlySet<number> = new Set();

const metricItemFieldIds = new Map<number, ReadonlyMap<string, number>>(
  manifestMetricFields.map(([, , , keyId, valueId]) => [
    keyId,
    new Map([['key', keyId], ['value', valueId]]),
  ]),
);
type MetricItemFields = {
  valueId: number;
  key: string | undefined;
  value: string | undefined;
};
const metricItemFieldLayouts = new WeakMap<
  AvroNode,
  Map<number, MetricItemFields>
>();

const metricReaders = manifestMetricFields.map((metric, index) => ({
  property: metric[0],
  id: metric[2],
  keyId: metric[3],
  valueId: metric[4],
  kind: metric[5],
  index,
  deferred: metricProperty(metric[0], index),
}));

export const absentFileMetrics = Object.freeze({
  columnSizes: null,
  valueCounts: null,
  nullCounts: null,
  nanCounts: null,
  lowerBounds: null,
  upperBounds: null,
});

export function compactMetricMask(file: ContentFileDescriptor): number {
  let mask = 0;
  for (const { property, index } of metricReaders) {
    if (file[property] != null) {
      mask |= 1 << index;
    }
  }
  return mask;
}

export function assignEmptyMetricMaps(
  file: ContentFileDescriptor, mask: number,
): void {
  for (let index = 0; index < metricReaders.length; index++) {
    const reader = metricReaders[index];
    if (reader) {
      const { property } = reader;
      if ((mask & (1 << index)) !== 0) {
        Object.defineProperty(file, property, reader.deferred);
      } else {
        file[property] = null;
      }
    }
  }
}

function readIntBoundValue(
  cursor: AvroArrayCursor,
): number | typeof invalidIntBound {
  const size = cursor.readLong();
  const start = cursor.skip(size);
  return size === 4 ? cursor.buf.readInt32LE(start) : invalidIntBound;
}

function metricArrayReader(
  metric: MetricField, selected: ReadonlySet<number> | undefined,
  intBoundId?: number,
) {
  const [, , , , , kind] = metric;
  const omitValues = selected?.size === 0;
  const patterns = intBoundId === undefined && selected && selected.size > 0
    ? new MetricPatterns() : undefined;
  let fieldMarks: Uint32Array | undefined;
  // Values such as record counts often repeat across a manifest's columns.
  const counts = kind === 'long' && !omitValues
    ? new Map<number, bigint>() : undefined;
  let generation = 0;
  return (cursor: AvroArrayCursor) => {
    const start = cursor.pos;
    const match = patterns?.find(cursor.buf, start);
    if (match?.template) {
      // The saved array includes its terminator and was validated on read.
      cursor.countCollectionItems(match.template.items);
      cursor.pos += match.bytes.length;
      return match.template;
    }
    let bound: number | typeof invalidIntBound | undefined;
    let firstId: number | undefined;
    // Zigzag encodes a positive block count of one as 2.
    if (omitValues && cursor.buf[cursor.pos] === 2) {
      cursor.pos++;
      cursor.countCollectionItems(1);
      firstId = cursor.int();
      if (kind === 'bytes') {
        if (firstId === intBoundId) {
          bound = readIntBoundValue(cursor);
        } else {
          cursor.skipBytes();
        }
      } else {
        cursor.skipLong();
      }
      if (cursor.buf[cursor.pos] === 0) {
        cursor.pos++;
        return bound ?? emptyProjectedMetric;
      }
    }
    const metrics = omitValues ? undefined : new Map<number, MetricValue>();
    const marks = (fieldMarks ??= new Uint32Array(initialFieldMarkCapacity));
    let otherFields: Set<number> | undefined;
    if (generation === 0xffff_ffff) {
      marks.fill(0);
      generation = 0;
    }
    generation++;
    if (firstId !== undefined) {
      // The next block can repeat a field from the first block.
      if (firstId >= 0 && firstId < marks.length) {
        marks[firstId] = generation;
      } else {
        otherFields = new Set([firstId]);
      }
    }
    let items = 0;
    readAvroCollection(cursor, () => {
      items++;
      const id = cursor.int();
      if (id >= 0 && id < marks.length) {
        if (marks[id] === generation) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Duplicate metrics field ID ${id}`,
          );
        }
        marks[id] = generation;
      } else {
        otherFields ??= new Set();
        if (otherFields.has(id)) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Duplicate metrics field ID ${id}`,
          );
        }
        otherFields.add(id);
      }
      if (kind === 'bytes') {
        if (id === intBoundId) {
          bound = readIntBoundValue(cursor);
        } else if (metrics && (!selected || selected.has(id))) {
          metrics.set(id, cursor.readBytes());
        } else {
          cursor.skipBytes();
        }
      } else {
        // Avro zigzag encoding stores the sign in the first bit.
        const first = cursor.buf[cursor.pos];
        if (
          metrics && first !== undefined && (first & 1) === 0 &&
          (!selected || selected.has(id))
        ) {
          metrics.set(id, cursor.long(counts));
        } else {
          cursor.skipLong();
        }
      }
    });
    if (metrics && match) {
      match.template = new MetricTemplate(items, metrics, kind === 'bytes');
      return match.template;
    }
    patterns?.remember(cursor.buf, start, cursor.pos, items);
    return bound ?? metrics ?? emptyProjectedMetric;
  };
}

export function selectedFileMetrics(
  header: AvroHeader,
  selected?: ReadonlySet<number>,
): AvroRecordDecoder | undefined {
  const writer = header.schema;
  if (typeof writer === 'string') {
    return;
  }
  const key = selected
    ? Array.from(selected).sort((left, right) => left - right).join(',')
    : '*';
  let cached = projectedManifestDecoders.get(writer);
  const previous = cached?.get(key);
  if (previous !== undefined) {
    return previous ?? undefined;
  }
  const decoder = projectedManifestDecoder(writer, selected);
  if (!cached) {
    projectedManifestDecoders.set(writer, (cached = new Map()));
  }
  if (cached.size === 4) {
    const oldest = cached.keys().next();
    cached.delete(requiredValue(
      oldest.value,
      "selectedFileMetrics oldest.value value",
    ));
  }
  cached.set(key, decoder ?? null);
  return decoder;
}

function projectedManifestDecoder(
  writer: Exclude<AvroSchema, string>,
  selected: ReadonlySet<number> | undefined,
): AvroRecordDecoder | undefined {
  if (isArray(writer) || writer.type !== 'record') {
    return;
  }
  const file = writer.fields?.find(
    (field) => field['field-id'] === manifestField.dataFile,
  )?.type;
  if (!file || typeof file === 'string' || isArray(file) ||
      file.type !== 'record') {
    return;
  }
  const arrays = new Map<object, (cursor: AvroArrayCursor) => unknown>();
  for (const metric of manifestMetricFields) {
    const array = selectedMetricArray(file, metric);
    if (array) {
      arrays.set(array, metricArrayReader(metric, selected));
    }
  }
  if (arrays.size) {
    // Manifest normalization consumes the entry and file before advancing.
    return {
      type: compileAvroArrayProjection(writer, arrays, new Map([
        [writer, 'outerRecord'], [file, 'innerRecord'],
      ])),
    };
  }
}

function selectedMetricArray(
  file: AvroNode,
  [, , id, keyId, valueId, kind]: MetricField,
): AvroNode | undefined {
  const type = file.fields?.find((field) => field['field-id'] === id)?.type;
  const array = isArray(type)
    ? type.find((branch) => branch !== 'null')
    : type;
  if (!array || typeof array === 'string' || array.type !== 'array') {
    return;
  }
  const item = array.items;
  if (
    !item ||
    typeof item === 'string' ||
    isArray(item) ||
    item.type !== 'record' ||
    item.fields?.length !== 2
  ) {
    return;
  }
  const [keyField, valueField] = item.fields;
  if (
    keyField?.['field-id'] !== keyId ||
    keyField.type !== 'int' ||
    valueField?.['field-id'] !== valueId ||
    valueField.type !== kind
  ) {
    return;
  }
  return array;
}

export function probeMetricArray(
  file: AvroNode, metric: MetricField, intBoundId: number,
) {
  if (selectedMetricArray(file, metric)) {
    return metricArrayReader(metric, noMetricFields, intBoundId);
  }
}

export function omitFileMetrics(
  header: AvroHeader,
): AvroRecordDecoder | undefined {
  const cached = manifestDecoders.get(header.type);
  if (cached !== undefined) {
    return cached ?? undefined;
  }
  const writer = header.schema;
  let decoder: AvroRecordDecoder | undefined;
  if (
    typeof writer !== 'string' &&
    !Array.isArray(writer) &&
    writer.type === 'record' &&
    writer.fields
  ) {
    const file = writer.fields.find((field) => field['field-id'] === 2);
    const type = file?.type;
    if (
      type !== undefined &&
      typeof type !== 'string' &&
      !Array.isArray(type) &&
      type.type === 'record' &&
      type.fields
    ) {
      try {
        const fields = type.fields.filter(
          (field) =>
            field['field-id'] === undefined ||
            !metricFieldIds.has(field['field-id']),
        );
        const reader = compile({
          ...writer,
          fields: writer.fields.map((field) =>
            field === file ? { ...field, type: { ...type, fields } } : field,
          ),
        });
        decoder = {
          type: reader,
          resolver: reader.createResolver(header.type),
        };
      } catch {
        // A field being read can reference a named type defined by a skipped
        // field.
      }
    }
  }
  manifestDecoders.set(header.type, decoder ?? null);
  return decoder;
}

export function avroMetrics(
  values: ReadonlyMap<number, bigint | Uint8Array> | null | undefined,
) {
  return values == null
    ? null
    : Array.from(values, ([key, value]) => ({
        key,
        value: typeof value === 'bigint' ? value : Buffer.from(value),
      }));
}

function readMetrics<T>(
  items: AvroNode,
  values: unknown[],
  keyId: number,
  valueId: number,
  convert: (value: unknown) => T,
  selected?: ReadonlySet<number>,
): Map<number, T> {
  const result = new Map<number, T>();
  if (values.length === 0) {
    return result;
  }
  let layouts = metricItemFieldLayouts.get(items);
  let itemFields = layouts?.get(keyId);
  if (!itemFields || itemFields.valueId !== valueId) {
    const fields = avroRecordFieldIndex(
      items,
      metricItemFieldIds.get(keyId) ??
        new Map([['key', keyId], ['value', valueId]]),
    );
    itemFields = {
      valueId,
      key: fields.get(keyId)?.name,
      value: fields.get(valueId)?.name,
    };
    if (!layouts) {
      metricItemFieldLayouts.set(items, (layouts = new Map()));
    }
    layouts.set(keyId, itemFields);
  }
  const { key, value } = itemFields;
  const seen = new Set<number>();
  for (const item of values) {
    const row = object(item, 'Avro row');
    const id = integer(key === undefined ? undefined : row[key], 'metrics key');
    if (seen.has(id)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Duplicate metrics field ID ${id}`,
      );
    }
    seen.add(id);
    if (!selected || selected.has(id)) {
      try {
        result.set(id, convert(value === undefined ? undefined : row[value]));
      } catch (error) {
        if (!(error instanceof IcebergError)) {
          throw error;
        }
      }
    }
  }
  return result;
}

export function readFileMetrics(
  file: ContentFileDescriptor,
  get: (id: number) => unknown,
  fields: ReadonlyMap<number, AvroField>,
  node: ReturnType<typeof avroNodeResolver>,
  fileNode: AvroNode,
  selectedMetrics: ReadonlySet<number> | undefined,
  projected: boolean,
  compactEmptyStats = false,
): void {
  let pending: PendingMetrics | undefined;
  const metricValues: Partial<Record<MetricField[0], unknown>> = file;
  for (
    const { property, id, keyId, valueId, kind, index, deferred }
      of metricReaders
  ) {
    const value = get(id);
    if (value == null) {
      metricValues[property] = null;
      continue;
    }
    if (value === emptyProjectedMetric) {
      if (compactEmptyStats) {
        metricValues[property] = compactEmptyMetric;
      } else {
        Object.defineProperty(file, property, deferred);
      }
      continue;
    }
    if (value instanceof MetricTemplate) {
      pending ??= { values: [], mask: 0 };
      pending.values[index] = value;
      pending.mask |= 1 << index;
      Object.defineProperty(file, property, deferred);
      continue;
    }
    // Only the projected wire reader can produce a Map for these fields.
    if (projected && kind === 'long' && projectedMap<bigint>(value)) {
      metricValues[property] = value;
      continue;
    }
    if (projected && kind === 'bytes' && projectedMap<Uint8Array>(value)) {
      metricValues[property] = value;
      continue;
    }
    const field = fields.get(id);
    if (!field) {
      metricValues[property] = null;
      continue;
    }
    const array = node(field.type, fileNode);
    if (array.type !== 'array' || !array.items || !isArray(value)) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid manifest metrics');
    }
    const items = node(array.items, array);
    if (kind === 'long') {
      metricValues[property] = readMetrics(
        items,
        value,
        keyId,
        valueId,
        (item) => nonnegative(item, property),
        selectedMetrics,
      );
    } else {
      metricValues[property] = readMetrics(
        items,
        value,
        keyId,
        valueId,
        binary,
        selectedMetrics,
      );
    }
  }
  if (pending) {
    rememberMetrics(file, pending);
  }
}

const projectedMap = <Value>(value: unknown): value is Map<number, Value> =>
  value instanceof Map;
