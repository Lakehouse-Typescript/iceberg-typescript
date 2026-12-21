import { IcebergError } from '../../errors.js';
import type { LocalTable } from '../../table/local-table.js';
import { GC_ENABLED } from '../../table/properties.js';
import type { SnapshotCleanupLevel } from '../expiration/files.js';
import {
  defaultOrphanFileAgeMs,
} from '../../catalog/sql/maintenance/policies.js';
import {
  numberSetting,
  storedMaintenancePolicyNumber,
} from './scheduler.js';

type MaintenanceConfig = Readonly<Record<string, unknown>>;

export function processSnapshotExpiry(
  table: LocalTable,
  config: MaintenanceConfig,
  signal: AbortSignal,
  now: number,
): Promise<{ metadataLocation: string }> | { skipped: string } {
  const ageMs = optionalNumber(config['max-snapshot-age-ms']);
  const retainLast = optionalNumber(config['min-snapshots-to-keep']);
  const cleanExpiredMetadata = config['clean-expired-metadata'];
  const cleanupLevel = config['cleanup-level'];
  if (cleanupLevel !== undefined && !isSnapshotCleanupLevel(cleanupLevel)) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid stored snapshot cleanup level',
    );
  }
  if (
    cleanupLevel !== undefined && cleanupLevel !== 'none' &&
    !garbageCollectionEnabled(table)
  ) {
    return { skipped: 'gc-disabled' };
  }
  return table.expireSnapshots({
    ...(ageMs !== undefined && { olderThan: now - ageMs }),
    ...(retainLast !== undefined && { retainLast }),
    ...(typeof cleanExpiredMetadata === 'boolean' && {
      cleanExpiredMetadata,
    }),
    ...(cleanupLevel !== undefined && { cleanupLevel }),
    signal,
  }).then(({ metadataLocation }) => ({ metadataLocation }));
}

export async function processOrphanFileRemoval(
  table: LocalTable,
  config: MaintenanceConfig,
  signal: AbortSignal,
  now: number,
): Promise<unknown> {
  const ageMs = numberSetting(
    config['older-than-ms'], defaultOrphanFileAgeMs,
  );
  const dryRun = config['dry-run'] !== false;
  if (!dryRun && !garbageCollectionEnabled(table)) {
    return { skipped: 'gc-disabled' };
  }
  return table.removeOrphanFiles({
    olderThan: now - ageMs,
    dryRun,
    trustedLocation: table.metadata.location,
    signal,
  });
}

export async function processDataCompaction(
  table: LocalTable,
  config: MaintenanceConfig,
  signal: AbortSignal,
): Promise<{ metadataLocation: string }> {
  const targetFileSizeBytes = optionalNumber(config['target-file-size-bytes']);
  const minInputFiles = optionalNumber(config['min-input-files']);
  const maxFilesToRewrite = optionalNumber(config['max-files-to-rewrite']);
  const updated = await table.compact({
    ...(targetFileSizeBytes !== undefined && { targetFileSizeBytes }),
    selection: {
      ...(minInputFiles !== undefined && { minInputFiles }),
      ...(maxFilesToRewrite !== undefined && { maxFilesToRewrite }),
    },
    signal,
  });
  return { metadataLocation: updated.metadataLocation };
}

export async function processManifestRewrite(
  table: LocalTable,
  config: MaintenanceConfig,
  signal: AbortSignal,
): Promise<{ metadataLocation: string } | { skipped: string }> {
  const targetSizeBytes = optionalNumber(config['target-size-bytes']);
  const content = config.content;
  if (
    content !== undefined && content !== 'data' && content !== 'deletes' &&
    content !== 'all'
  ) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid stored manifest rewrite content',
    );
  }
  const refreshStatistics = config['refresh-statistics'];
  if (
    typeof refreshStatistics !== 'undefined' &&
    typeof refreshStatistics !== 'boolean'
  ) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid stored statistics refresh setting',
    );
  }
  const skipIfOptimal = config['skip-if-optimal'];
  if (skipIfOptimal !== undefined && typeof skipIfOptimal !== 'boolean') {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid stored skip-if-optimal setting',
    );
  }
  const currentSnapshotId = table.metadata['current-snapshot-id'];
  const currentSnapshot = currentSnapshotId == null
    ? undefined
    : table.metadata.snapshots?.find((snapshot) =>
      snapshot['snapshot-id'] === currentSnapshotId
    );
  if (
    refreshStatistics && (
      table.metadata['format-version'] !== 4 ||
      (content !== undefined && content !== 'data') ||
      (currentSnapshot !== undefined &&
        currentSnapshot['root-manifest'] === undefined)
    )
  ) {
    return { skipped: 'statistics-refresh-requires-native-v4-data-manifests' };
  }
  const updated = await table.rewriteManifests({
    ...(targetSizeBytes !== undefined && { targetSizeBytes }),
    ...(content !== undefined && { content }),
    ...(refreshStatistics !== undefined && { refreshStatistics }),
    ...(skipIfOptimal !== undefined && { skipIfOptimal }),
    signal,
  });
  return { metadataLocation: updated.metadataLocation };
}

export async function processPositionDeleteRewrite(
  table: LocalTable,
  config: MaintenanceConfig,
  signal: AbortSignal,
): Promise<{ metadataLocation: string } | { skipped: string }> {
  if (table.metadata['format-version'] < 2) {
    return { skipped: 'position-delete-rewrite-requires-v2' };
  }
  const minInputFiles = optionalNumber(config['min-input-files']);
  const maxFilesToRewrite = optionalNumber(config['max-files-to-rewrite']);
  const rewriteAll = config['rewrite-all'];
  const rewriteJobOrder = config['rewrite-job-order'];
  if (typeof rewriteAll !== 'undefined' && typeof rewriteAll !== 'boolean') {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid stored rewrite-all setting',
    );
  }
  if (
    rewriteJobOrder !== undefined && rewriteJobOrder !== 'none' &&
    rewriteJobOrder !== 'bytes-asc' && rewriteJobOrder !== 'bytes-desc' &&
    rewriteJobOrder !== 'files-asc' && rewriteJobOrder !== 'files-desc'
  ) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid stored rewrite job order',
    );
  }
  const updated = await table.rewritePositionDeleteFiles({
    selection: {
      ...(minInputFiles !== undefined && { minInputFiles }),
      ...(maxFilesToRewrite !== undefined && { maxFilesToRewrite }),
      ...(rewriteAll !== undefined && { rewriteAll }),
      ...(rewriteJobOrder !== undefined && { rewriteJobOrder }),
    },
    signal,
  });
  return { metadataLocation: updated.metadataLocation };
}

export async function processEqualityDeleteConversion(
  table: LocalTable,
  signal: AbortSignal,
): Promise<{ metadataLocation: string } | { skipped: string }> {
  if (table.metadata['format-version'] < 3) {
    return { skipped: 'equality-delete-conversion-requires-v3' };
  }
  const updated = await table.convertEqualityDeletes({ signal });
  return { metadataLocation: updated.metadataLocation };
}

export async function processDanglingDeleteRemoval(
  table: LocalTable,
  signal: AbortSignal,
): Promise<{ metadataLocation: string }> {
  const updated = await table.removeDanglingDeletes({ signal });
  return { metadataLocation: updated.metadataLocation };
}

function optionalNumber(value: unknown): number | undefined {
  if (value === undefined) {
    return;
  }
  return storedMaintenancePolicyNumber(value);
}

function garbageCollectionEnabled(table: LocalTable): boolean {
  return (table.metadata.properties?.[GC_ENABLED] ?? 'true').toLowerCase() ===
    'true';
}

function isSnapshotCleanupLevel(
  value: unknown,
): value is SnapshotCleanupLevel {
  return value === 'none' || value === 'metadata-only' || value === 'all';
}
