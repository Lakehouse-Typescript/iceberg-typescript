import { IcebergError } from '../../errors.js';
import { parquetColumnStatisticsEnabled }
  from '../../metadata/column-properties.js';
import { GeospatialMetrics } from '../../geospatial/metrics.js';
import { binary } from '../../values/index.js';
import { parquetFieldName, parquetSchemaPaths } from '../layout.js';
import type { RowGroup, SchemaElement } from '../types.js';
import { encodeNestedValues } from './nested-values.js';
import type { ParquetColumnData } from './nested-values.js';

export function writeGeospatialStatistics(
  groups: RowGroup[],
  schema: SchemaElement[],
  columns: ParquetColumnData[],
  properties: Readonly<Record<string, string>>,
): void {
  const paths = parquetSchemaPaths(schema);
  const data = new Map(columns.map((column) => [column.name, column.data]));
  let start = 0;
  for (const group of groups) {
    const end = start + Number(group.num_rows);
    for (const { meta_data: column } of group.columns) {
      if (!column) {
        continue;
      }
      const path = paths.get(JSON.stringify(column.path_in_schema));
      if (!path) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Missing schema for Parquet column ${column.path_in_schema.join(
            '.')}`,
        );
      }
      const logical = path.at(-1)?.element.logical_type;
      if (logical?.type !== 'GEOMETRY' && logical?.type !== 'GEOGRAPHY') {
        continue;
      }
      const name = parquetFieldName(path);
      if (
        name !== undefined &&
        !parquetColumnStatisticsEnabled(properties, name)
      ) {
        continue;
      }
      const root = column.path_in_schema[0];
      const values = root === undefined ? undefined : data.get(root);
      if (!values) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Missing values for Parquet column ${column.path_in_schema.join(
            '.')}`,
        );
      }
      const statistics = logical.type === 'GEOGRAPHY'
        ? new GeospatialMetrics(true, logical.algorithm)
        : new GeospatialMetrics(false);
      for (const value of encodeNestedValues(path, values.slice(start, end))
        .values) {
        if (value != null) {
          statistics.add(binary(value));
        }
      }
      const result = statistics.parquetStatistics();
      if (result) {
        column.geospatial_statistics = result;
      }
    }
    start = end;
  }
}
