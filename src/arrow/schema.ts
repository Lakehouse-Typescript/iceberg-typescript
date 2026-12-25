import {
  decimal, field, schema, struct, timestamp,
  type DataType, type Field, type RecordBatch, type Vector,
} from 'arrow-typescript';
import { IcebergError } from '../errors.js';
import { fileStruct } from '../values/file-value.js';
import { geospatialType } from '../geospatial/index.js';
import { isLineageMetadataId } from '../metadata/schema/columns.js';
import {
  decimalParts, fixedSize, lineageFields,
} from '../metadata/schema/schema.js';
import type {
  Field as IcebergField, FormatVersion, IcebergType, Schema as IcebergSchema,
} from '../metadata/index.js';
import type { ColumnScanOptions } from '../scan/planning/options.js';
import { projectedFields } from '../scan/projection.js';
import { isVectorType, requireVectorParts } from '../metadata/schema/vector.js';
import { arrowIcebergType } from './metadata.js';

export type ArrowBatch = RecordBatch;
export type ArrowColumns = readonly Vector[];

function arrowType(type: IcebergType): DataType {
  if (typeof type !== 'string') {
    switch (type.type) {
      case 'struct':
        return struct(type.fields.map((child) => arrowField(child)));
      case 'list':
        return {
          kind: 'list',
          child: arrowField({
            name: 'element',
            id: type['element-id'],
            type: type.element,
            required: type['element-required'],
          }),
        };
      case 'map': {
        const key = arrowField({
          name: 'key', id: type['key-id'], type: type.key, required: true,
        });
        const value = arrowField({
          name: 'value', id: type['value-id'], type: type.value,
          required: type['value-required'],
        });
        return {
          kind: 'map', keysSorted: false,
          child: field('entries', struct([key, value]), false),
        };
      }
    }
  }
  if (isVectorType(type)) {
    const { element } = requireVectorParts(type);
    return { kind: 'list', child: field('element', element, false) };
  }
  switch (type) {
    case 'boolean': return 'bool';
    case 'int': return 'int32';
    case 'long': return 'int64';
    case 'float': return 'float32';
    case 'double': return 'float64';
    case 'date': return 'date32';
    case 'time': return { kind: 'time', unit: 'us' };
    case 'timestamp': return timestamp('us');
    case 'timestamptz': return timestamp('us', 'UTC');
    case 'timestamp_ns': return timestamp('ns');
    case 'timestamptz_ns': return timestamp('ns', 'UTC');
    case 'string': return 'utf8';
    case 'uuid': return { kind: 'fixedSizeBinary', byteWidth: 16 };
    case 'binary': return 'binary';
    case 'unknown': return 'null';
    case 'variant':
      return struct([
        field('metadata', 'binary', false), field('value', 'binary', false),
      ]);
  }
  const parts = decimalParts(type);
  if (parts) {
    return decimal(parts[0], parts[1], 128);
  }
  const width = fixedSize(type);
  if (width !== undefined) {
    return { kind: 'fixedSizeBinary', byteWidth: width };
  }
  if (geospatialType(type)) {
    return 'binary';
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE', `Unsupported Iceberg type for Arrow: ${type}`,
  );
}

function arrowField(source: IcebergField, topLevel = false): Field {
  const { name, id, type, doc, required } = source;
  const metadata: Record<string, string> = { 'PARQUET:field_id': String(id) };
  if (doc !== undefined) {
    metadata['iceberg.doc'] = doc;
  }
  if (typeof type === 'string') {
    metadata[arrowIcebergType] = type;
    if (type === 'uuid' || type === 'variant') {
      metadata['ARROW:extension:name'] =
        type === 'uuid' ? 'arrow.uuid' : 'arrow.parquet.variant';
      metadata['ARROW:extension:metadata'] = '';
    } else {
      const geo = topLevel ? geospatialType(type) : undefined;
      if (geo) {
        metadata['ARROW:extension:name'] = 'geoarrow.wkb';
        metadata['ARROW:extension:metadata'] = JSON.stringify({
          crs: geo.crs,
          ...(/^[\w.-]+:[\w.-]+$/.test(geo.crs) && {
            crs_type: 'authority_code',
          }),
          ...(geo.type === 'GEOGRAPHY' && {
            edges: geo.algorithm.toLowerCase(),
          }),
        });
      }
    }
  }
  const physical = arrowType(type === 'file' ? fileStruct(id) : type);
  return field(name, physical, !required, metadata);
}

export function scanArrowLayout(
  source: IcebergSchema,
  options: ColumnScanOptions,
  version: FormatVersion = 3,
) {
  const projection = projectedFields(
    source, options.columns, options.caseSensitive,
  );
  const additional = options.lineage
    ? lineageFields(
        source.fields.filter((item) => !isLineageMetadataId(item.id)),
        version,
      ).filter((item) => !projection.some((other) => other.id === item.id))
    : [];
  const fields = [...projection, ...additional].map((f) => arrowField(f, true));
  const outputSchema = schema(fields, {
    'iceberg.schema-id': String(source['schema-id']),
  });
  return {
    fields, outputSchema, dictionary: options.arrowStringEncoding !== 'utf8',
  };
}
