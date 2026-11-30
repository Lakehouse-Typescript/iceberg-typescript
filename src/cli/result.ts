import { isRecord } from '../metadata/index.js';

export function result(value: unknown): unknown {
  if (value && typeof value === 'object' && 'metadata' in value) {
    const metadata = value.metadata;
    if (
      isRecord(metadata) &&
      typeof metadata['format-version'] === 'number'
    ) {
      return {
        metadataLocation:
          'metadataLocation' in value ? value.metadataLocation : undefined,
        formatVersion: metadata['format-version'],
        currentSnapshotId: metadata['current-snapshot-id'] ?? null,
      };
    }
  }
  return value ?? { ok: true };
}
