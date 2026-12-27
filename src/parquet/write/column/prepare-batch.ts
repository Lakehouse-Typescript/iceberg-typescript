import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import { projJsonProperty } from '../../../geospatial/index.js';
import { isRecord } from '../../../metadata/schema/values.js';
import type { Field, Schema } from '../../../metadata/index.js';
import type { Variant } from '../../../variant/index.js';
import {
  planVariantShredding,
  variantInferenceRows,
} from '../../../variant/shredding.js';
import type { DecodedArray, SchemaElement } from '../../types.js';
import { physicalParquetColumns } from './record-columns.js';
import { element } from '../schema-elements.js';

function isVariantValue(value: unknown): value is Variant | null {
  return (
    value === null ||
    (isRecord(value) &&
      value.metadata instanceof Uint8Array &&
      value.value instanceof Uint8Array)
  );
}

export type VariantLayouts = Map<
  number,
  ReturnType<typeof planVariantShredding>
>;

/** Already validated physical values, in schema order. */
export interface ParquetColumnBatch {
  readonly length: number;
  physicalColumns(): { field: Field; data: DecodedArray }[];
}

export function prepareParquetBatch(
  schema: Schema,
  input: unknown[] | ParquetColumnBatch,
  properties: Readonly<Record<string, string>>,
  deleteFile: boolean,
  variantLayouts: VariantLayouts = new Map(),
) {
  const physical = Array.isArray(input)
    ? physicalParquetColumns(schema, input)
    : input.physicalColumns();
  const fileschema: SchemaElement[] = [
    { name: 'table', num_children: physical.length },
  ];
  const crsDefinitions = new Map<string, string>();
  const geospatial = new Set<number>();
  const shreddedVariants = new Set<number>();
  const variantSample =
    !deleteFile && physical.some(({ field }) => field.type === 'variant')
      ? variantInferenceRows(properties)
      : 0;
  const columnData = physical.map(({ field, data }) => {
    const elements = element(field.type, field.name, field.id, field.required);
    let shredded: ReturnType<typeof planVariantShredding>;
    let encoded = data;
    if (variantSample && field.type === 'variant') {
      if (!Array.isArray(data) || !data.every(isVariantValue)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Invalid Parquet Variant column ${field.name}`,
        );
      }
      if (!variantLayouts.has(field.id)) {
        variantLayouts.set(field.id, planVariantShredding(data, variantSample));
      }
      shredded = variantLayouts.get(field.id);
      if (shredded) {
        encoded = shredded.encode(data);
      }
    }
    if (shredded) {
      shreddedVariants.add(field.id);
      const root = requiredValue(
        elements[0],
        "prepareParquetBatch elements element",
      );
      root.num_children = 3;
      elements.pop();
    }
    for (const column of shredded
      ? elements.concat(shredded.elements)
      : elements) {
      fileschema.push(column);
      const logical = column.logical_type;
      if (logical?.type !== 'GEOMETRY' && logical?.type !== 'GEOGRAPHY') {
        continue;
      }
      geospatial.add(requiredValue(
        column.field_id,
        "prepareParquetBatch column.field_id value",
      ));
      const key = projJsonProperty(logical.crs);
      if (key !== undefined) {
        const definition = Object.hasOwn(properties, key)
          ? properties[key]
          : undefined;
        if (definition === undefined) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Missing PROJJSON table property ${key}`,
          );
        }
        crsDefinitions.set(key, definition);
      }
    }
    return { name: field.name, data: encoded };
  });
  return {
    fileschema,
    crsDefinitions,
    geospatial,
    shreddedVariants,
    columnData,
  };
}
