import { IcebergError } from '../errors.js';
import {
  boxesIntersect, decodeGeospatialBox, geospatialType, validBox,
} from '../geospatial/index.js';
import { GeospatialMetrics } from '../geospatial/metrics.js';
import { isWgs84 } from '../geospatial/ellipsoid.js';
import { binary } from '../values/index.js';
import type { BoundColumn } from './column.js';
import type { BoundPredicate, SpatialPredicate } from './types.js';

export function bindSpatial(
  column: BoundColumn,
  predicate: SpatialPredicate,
): BoundPredicate {
  const type = typeof column.type === 'string'
    ? geospatialType(column.type)
    : undefined;
  if (!type || column.transform !== undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Bounding-box intersection requires a spatial column',
    );
  }
  const geography = type.type === 'GEOGRAPHY';
  const wgs84Edges = geography && isWgs84(type.crs);
  const bounds = predicate.bounds && { ...predicate.bounds };
  if (!bounds || !validBox(bounds, geography)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid spatial bounding box');
  }
  const { xmin, xmax, ymin, ymax } = bounds;
  const horizontalBounds = { xmin, xmax, ymin, ymax };
  const { id } = column;
  return column.bind({
    fieldIds: new Set([id]),
    project: () => () => true,
    mightMatch(file, negated = false) {
      if (negated) {
        return true;
      }
      const stored = decodeGeospatialBox(
        file.lowerBounds?.get(id), file.upperBounds?.get(id), geography,
      );
      if (!stored) {
        return true;
      }
      if (type.type === 'GEOGRAPHY') {
        if (
          type.algorithm !== 'SPHERICAL' ||
          stored.ymin === -90 || stored.ymax === 90
        ) {
          return true;
        }
        const longitudeSpan = stored.xmin <= stored.xmax
          ? stored.xmax - stored.xmin
          : stored.xmax + 360 - stored.xmin;
        // A wide file envelope can contain every point of a geographic
        // collection while its shortest row envelope crosses the seam.
        if (longitudeSpan >= 180) {
          stored.xmin = -180;
          stored.xmax = 180;
        }
      }
      // Z and M bounds describe only the rows that have those coordinates.
      return boxesIntersect(stored, horizontalBounds, geography);
    },
  }, (value) => {
    if (value == null) {
      return false;
    }
    const summary = type.type === 'GEOGRAPHY'
      ? new GeospatialMetrics(true, type.algorithm, wgs84Edges)
      : new GeospatialMetrics(false);
    summary.add(binary(value));
    if (!summary.valid) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid spatial WKB');
    }
    const rowBounds = summary.box('row');
    if (type.type === 'GEOGRAPHY' && rowBounds && summary.usesWorldBounds) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Cannot compute the row envelope for ${type.algorithm} geography`,
      );
    }
    return rowBounds !== undefined &&
      boxesIntersect(rowBounds, bounds, geography);
  });
}
