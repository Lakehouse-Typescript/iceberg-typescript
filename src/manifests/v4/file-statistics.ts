import { isLiveTrackingStatus } from '../wire.js';
import { rowIdField, sequenceField, timestampField }
  from '../../metadata/schema/columns.js';
import { geospatialType } from '../../geospatial/index.js';
import { encodeGeospatialBound } from '../../geospatial/metrics.js';
import type { ContentFileDescriptor } from '../index.js';
import { indexSchema, schemaFor } from '../../metadata/index.js';
import type { Field, IcebergType, TableMetadata }
  from '../../metadata/index.js';
import {
  compareValues,
  decodeSingleValue,
  encodeSingleValue,
  hasBounds,
  metricsColumns,
} from '../../metrics/index.js';
import type { PredicateMetrics } from '../../predicate/index.js';
import {
  v4StatsFieldSupported,
  v4StatsWriteLayout,
} from './stats-schema.js';
import type { V4FieldStats, V4TrackedFile } from './types.js';
import { unpackVariant, variantBytes } from '../../variant/index.js';
import { statsOnlyFieldType } from '../../metadata/metrics/fields.js';
import { allowsPrimitivePromotion } from '../../values/index.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';

function encodeBound(
  type: IcebergType | undefined,
  bound: unknown,
): Uint8Array | undefined {
  if (bound == null || type === undefined) {
    return;
  }
  if (type === 'variant') {
    const { metadata, value } = variantBytes(bound);
    return Buffer.concat([metadata, value]);
  }
  if (typeof type === 'string' && hasBounds(type)) {
    return encodeSingleValue(type, bound);
  }
  if (
    typeof bound === 'object' &&
    'x' in bound &&
    'y' in bound &&
    typeof bound.x === 'number' &&
    typeof bound.y === 'number'
  ) {
    return encodeGeospatialBound(
      bound.x,
      bound.y,
      'z' in bound && typeof bound.z === 'number' ? bound.z : undefined,
      'm' in bound && typeof bound.m === 'number' ? bound.m : undefined,
    );
  }
}

function decodeBound(
  type: IcebergType,
  bound: Uint8Array | undefined,
): unknown {
  if (!bound || typeof type !== 'string') {
    return;
  }
  if (geospatialType(type)) {
    const bytes = Buffer.from(bound.buffer, bound.byteOffset, bound.byteLength);
    if (bytes.length !== 16 && bytes.length !== 24 && bytes.length !== 32) {
      return;
    }
    const x = bytes.readDoubleLE(0);
    const y = bytes.readDoubleLE(8);
    const z = bytes.length >= 24 ? bytes.readDoubleLE(16) : NaN;
    const m = bytes.length === 32 ? bytes.readDoubleLE(24) : NaN;
    if (!Number.isFinite(x) || !Number.isFinite(y)) {
      return;
    }
    return {
      x,
      y,
      z: Number.isFinite(z) ? z : null,
      m: Number.isFinite(m) ? m : null,
    };
  }
  try {
    if (type === 'variant') {
      return unpackVariant(bound);
    }
    if (hasBounds(type)) {
      return decodeSingleValue(type, bound);
    }
  } catch {
    // A retired or promoted source may have stored bounds under a different
    // physical type.
  }
}

export function applyV4FileStatistics(
  file: ContentFileDescriptor,
  contentStats: ReadonlyMap<number, V4FieldStats> | undefined,
): void {
  for (const [id, stats] of contentStats ?? []) {
    if (stats.valueCount !== undefined) {
      (file.valueCounts ??= new Map()).set(id, stats.valueCount);
    }
    if (stats.nullCount !== undefined) {
      (file.nullCounts ??= new Map()).set(id, stats.nullCount);
    }
    if (stats.nanCount !== undefined) {
      (file.nanCounts ??= new Map()).set(id, stats.nanCount);
    }
    if (stats.totalBytes !== undefined) {
      (file.totalBytes ??= new Map()).set(id, stats.totalBytes);
    }
    const lower = encodeBound(stats.boundType, stats.lowerBound);
    const upper = encodeBound(stats.boundType, stats.upperBound);
    if (lower) {
      (file.lowerBounds ??= new Map()).set(id, lower);
    }
    if (upper) {
      (file.upperBounds ??= new Map()).set(id, upper);
    }
  }
}

export function v4LeafBounds(
  file: V4TrackedFile,
): PredicateMetrics | undefined {
  const info = file.manifestInfo;
  if (
    !info ||
    !file.tightStats ||
    !file.contentStats?.size ||
    file.columnFiles?.length
  ) {
    return;
  }
  const recordCount =
    info.addedRowsCount + info.existingRowsCount + info.modifiedRowsCount;
  if (recordCount === 0n) {
    return;
  }
  const lowerBounds = new Map<number, Uint8Array>();
  const upperBounds = new Map<number, Uint8Array>();
  for (const [id, { boundType, lowerBound, upperBound }] of file.contentStats) {
    if (
      typeof boundType !== 'string' ||
      !hasBounds(boundType) ||
      lowerBound == null ||
      upperBound == null ||
      Number.isNaN(lowerBound) ||
      Number.isNaN(upperBound)
    ) {
      continue;
    }
    if (compareValues(boundType, lowerBound, upperBound) > 0) {
      continue;
    }
    lowerBounds.set(id, encodeSingleValue(boundType, lowerBound));
    upperBounds.set(id, encodeSingleValue(boundType, upperBound));
  }
  // A leaf's physical row total may differ from the population summarized by
  // its bounds.
  return lowerBounds.size
    ? { recordCount, tightStats: false, lowerBounds, upperBounds }
    : undefined;
}

export class V4FileStatistics {
  private readonly fields: Map<number, Field>;
  private readonly derived = new Set<number>();

  constructor(table: TableMetadata, transformResolver?: TransformResolver) {
    const schema = schemaFor(table);
    this.fields = indexSchema(schema);
    for (const { id, path } of metricsColumns(schema)) {
      const field = this.fields.get(id);
      if (field) {
        this.fields.set(id, {
          ...field,
          name: path.map((part) => part.name).join('.'),
          required: path.every((part) => part.required),
        });
      }
    }
    this.fields.set(sequenceField.id, { ...sequenceField });
    this.fields.set(rowIdField.id, { ...rowIdField });
    this.fields.set(timestampField.id, { ...timestampField });
    for (const stat of table['stats-fields'] ?? []) {
      const id = stat['field-id'];
      const type = statsOnlyFieldType(table, stat, transformResolver);
      if (type !== undefined && v4StatsFieldSupported(id)) {
        this.fields.set(id, { id, name: `stats_${id}`, type, required: false });
        this.derived.add(id);
      }
    }
  }

  forFile(
    file: ContentFileDescriptor,
  ): ReadonlyMap<number, V4FieldStats> | undefined {
    const ids = new Set<number>();
    for (const values of [
      file.valueCounts,
      file.nullCounts,
      file.nanCounts,
      file.lowerBounds,
      file.upperBounds,
      file.totalBytes,
    ]) {
      if (values) {
        for (const id of values.keys()) {
          ids.add(id);
        }
      }
    }
    const metrics = new Map<number, V4FieldStats>();
    for (const id of ids) {
      const field = this.fields.get(id);
      if (!field || !v4StatsFieldSupported(id)) {
        continue;
      }
      const valueCount = file.valueCounts?.get(id);
      const nullCount = field.required ? undefined : file.nullCounts?.get(id);
      const nanCount =
        field.type === 'float' || field.type === 'double'
          ? file.nanCounts?.get(id)
          : undefined;
      const totalBytes = file.totalBytes?.get(id);
      const lowerBound = decodeBound(field.type, file.lowerBounds?.get(id));
      const upperBound = decodeBound(field.type, file.upperBounds?.get(id));
      if (
        valueCount === undefined &&
        nullCount === undefined &&
        nanCount === undefined &&
        totalBytes === undefined &&
        lowerBound === undefined &&
        upperBound === undefined
      ) {
        continue;
      }
      metrics.set(id, {
        valueCount,
        nullCount,
        nanCount,
        totalBytes,
        lowerBound,
        upperBound,
      });
    }
    return metrics.size ? metrics : undefined;
  }

  retainedManifestMetrics(
    contentStats: ReadonlyMap<number, V4FieldStats> | undefined,
  ): ReadonlyMap<number, V4FieldStats> | undefined {
    if (!contentStats?.size) {
      return;
    }
    const retained = new Map<number, V4FieldStats>();
    for (const [id, stats] of contentStats) {
      const type = this.fields.get(id)?.type;
      if (typeof type !== 'string') {
        continue;
      }
      const { boundType, lowerBound, upperBound, ...counts } = stats;
      if (boundType === type) {
        retained.set(id, stats);
      } else if (
        typeof boundType === 'string' &&
        allowsPrimitivePromotion(boundType, type, 4)
      ) {
        retained.set(id, {
          ...counts,
          lowerBound: decodeBound(type, encodeBound(boundType, lowerBound)),
          upperBound: decodeBound(type, encodeBound(boundType, upperBound)),
        });
      } else {
        retained.set(id, counts);
      }
    }
    return retained.size ? retained : undefined;
  }

  hasDerivedManifestMetrics(
    stats: ReadonlyMap<number, V4FieldStats> | undefined,
  ): boolean {
    if (stats) {
      for (const id of stats.keys()) {
        if (this.derived.has(id)) {
          return true;
        }
      }
    }
    return false;
  }

  tightLeafBounds(
    files: readonly V4TrackedFile[],
  ): ReadonlyMap<number, V4FieldStats> | undefined {
    if (
      files.some(
        (file) =>
          !file.tightStats ||
          !isLiveTrackingStatus(file.tracking.status),
      )
    ) {
      return;
    }
    const [first, ...remaining] = files;
    const bounds = new Map<number, V4FieldStats>();
    for (const [id, initial] of first?.contentStats ?? []) {
      const type = this.fields.get(id)?.type;
      if (
        typeof type !== 'string' ||
        !hasBounds(type) ||
        this.derived.has(id)
      ) {
        continue;
      }
      let { lowerBound, upperBound } = initial;
      if (lowerBound == null || upperBound == null) {
        continue;
      }
      let complete = true;
      for (const file of remaining) {
        const stats = file.contentStats?.get(id);
        if (stats?.lowerBound == null || stats.upperBound == null) {
          complete = false;
          break;
        }
        if (compareValues(type, stats.lowerBound, lowerBound) < 0) {
          lowerBound = stats.lowerBound;
        }
        if (compareValues(type, stats.upperBound, upperBound) > 0) {
          upperBound = stats.upperBound;
        }
      }
      if (complete) {
        bounds.set(id, { boundType: type, lowerBound, upperBound });
      }
    }
    return bounds.size ? bounds : undefined;
  }

  schema(files: readonly V4TrackedFile[]): Field[] {
    const ids = new Set(
      files.flatMap((file) =>
        file.contentStats ? [...file.contentStats.keys()] : [],
      ),
    );
    return [...this.fields].flatMap(([id, field]) =>
      ids.has(id) ? [field] : [],
    );
  }

  overlayLayout(): ReadonlyMap<number, Field> {
    return v4StatsWriteLayout(
      [...this.fields.values()].filter((field) =>
        v4StatsFieldSupported(field.id),
      ),
    );
  }
}
