import { hasLegacySpecs } from '../manifests/legacy-specs.js';
import {
  isUpgradeFormatVersion,
  type UpgradeFormatVersion,
  mainBranch,
  nextMetadataTimestamp,
} from '../metadata/schema/values.js';
import { randomUUID } from 'node:crypto';
import {
  upgradeIdentifierConstraints,
} from '../metadata/schema/constraints.js';
import { IcebergError } from '../errors.js';
import {
  hasLocationScheme, legacyAbsoluteMetadataPath, legacyPathPrefix,
} from '../metadata/location.js';
import { schemaFor, selectSnapshot, specsFor } from '../metadata/index.js';
import { legacySortOrders } from '../metadata/partitioning/layout.js';
import { isStatisticsPath, tableStatisticsEntries }
  from '../metadata/metrics/statistics.js';
import type { TableMetadata } from '../metadata/index.js';
import { defaultPartitionSpec } from '../partition/spec.js';
import { initialLastAssignedPartitionFieldId } from '../partition/field-ids.js';

export function upgradeTableMetadata(
  base: TableMetadata,
  version: UpgradeFormatVersion,
): TableMetadata {
  const previous = base['format-version'];
  if (version < previous) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Cannot downgrade Iceberg v${previous} to v${version}`,
    );
  }
  if (version === previous) {
    return base;
  }
  if (!isUpgradeFormatVersion(version)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported Iceberg format version ${version}`,
    );
  }
  if (hasLegacySpecs(base)) {
    throw new IcebergError(
      'INVALID_METADATA', 'Resolve legacy partition specs before upgrading',
    );
  }
  const metadata = { ...base, 'format-version': version };
  if (previous === 1) {
    const schema = schemaFor(base);
    const spec = defaultPartitionSpec(base);
    metadata['table-uuid'] ??= randomUUID();
    metadata.schemas ??= [schema];
    metadata['current-schema-id'] ??= schema['schema-id'];
    metadata['partition-specs'] ??= [spec];
    metadata['default-spec-id'] ??= spec['spec-id'];
    metadata['last-partition-id'] ??= Math.max(
      initialLastAssignedPartitionFieldId,
      ...specsFor(base).flatMap((item) =>
        item.fields.map((field) => field['field-id']),
      ),
    );
    Object.assign(metadata, legacySortOrders(base));
    metadata['last-sequence-number'] = 0n;
    const current = selectSnapshot(base);
    metadata.refs = { ...base.refs };
    if (current) {
      metadata.refs[mainBranch] ??= {
        type: 'branch',
        'snapshot-id': current['snapshot-id'],
      };
    }
    delete metadata.schema;
    delete metadata['partition-spec'];
  }
  if (version >= 3) {
    metadata['next-row-id'] ??= 0n;
  }
  if (version === 4) {
    metadata.location = legacyAbsoluteMetadataPath(metadata.location);
    if (!hasLocationScheme(metadata.location)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Iceberg v4 upgrade requires an absolute table location',
      );
    }
    const prefix = legacyPathPrefix(metadata.location);
    const qualify = (path: string) => legacyAbsoluteMetadataPath(path, prefix);
    if (metadata.snapshots) {
      metadata.snapshots = metadata.snapshots.map((snapshot) => {
        if (snapshot['manifest-list'] !== undefined) {
          return {
            ...snapshot,
            'manifest-list': qualify(snapshot['manifest-list']),
          };
        }
        if (snapshot.manifests === undefined) {
          return snapshot;
        }
        return {
          ...snapshot,
          manifests: snapshot.manifests.map(qualify),
        };
      });
    }
    if (metadata['metadata-log']) {
      metadata['metadata-log'] = metadata['metadata-log'].map((entry) => ({
        ...entry,
        'metadata-file': qualify(entry['metadata-file']),
      }));
    }
    if (Array.isArray(metadata.statistics)) {
      metadata.statistics = tableStatisticsEntries(metadata).map((entry) =>
        isStatisticsPath(entry) ? {
          ...entry,
          'statistics-path': qualify(entry['statistics-path']),
        } : entry,
      );
    }
    if (metadata['partition-statistics']) {
      metadata['partition-statistics'] = metadata['partition-statistics'].map(
        (entry) => ({
          ...entry,
          'statistics-path': qualify(entry['statistics-path']),
        }),
      );
    }
    return upgradeIdentifierConstraints(
      metadata,
      nextMetadataTimestamp(base['last-updated-ms']),
    );
  }
  return metadata;
}
