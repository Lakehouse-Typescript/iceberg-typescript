import type { FormatVersion } from '../../../../metadata/types.js';
import type { StorageCredential } from '../../../rest/types.js';
import type { IcebergRestTableEnrichment } from '../../types.js';

export function locationString(location: string | URL): string {
  return location instanceof URL ? location.href : location;
}

export function tableResponse<Metadata extends {
  'format-version': FormatVersion;
  location: string;
}>(
  metadata: Metadata,
  metadataLocation?: string | URL,
  storageCredentials: readonly StorageCredential[] = [],
  enrichment: IcebergRestTableEnrichment = {},
  options: { includeEmptyStorageCredentials?: boolean } = {},
) {
  return {
    metadata,
    ...(metadataLocation !== undefined && {
      'metadata-location': locationString(metadataLocation),
    }),
    config: enrichment.config ?? {},
    ...((storageCredentials.length > 0 ||
        options.includeEmptyStorageCredentials !== false) && {
      'storage-credentials': storageCredentials,
    }),
    ...(enrichment.readRestrictions !== undefined && {
      'read-restrictions': enrichment.readRestrictions,
    }),
    ...(enrichment.labels !== undefined && { labels: enrichment.labels }),
  };
}
