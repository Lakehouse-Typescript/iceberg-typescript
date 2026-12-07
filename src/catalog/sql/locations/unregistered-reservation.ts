import { isDeepStrictEqual } from 'node:util';
import { parseMetadata } from '../../../metadata/index.js';
import type { TableMetadata } from '../../../metadata/index.js';
import type { TableIdentifier } from '../../types.js';
import { isSameLocation } from './location.js';

import type { UnregisteredTableReservation } from './reservation-overlap.js';

export function registrationRecoverySource(
  reservation: UnregisteredTableReservation | undefined,
  metadata: TableMetadata,
  metadataLocation: string,
): TableIdentifier | undefined {
  if (!reservation) {
    return;
  }
  const reserved = parseMetadata(reservation.metadataJson);
  if (isDeepStrictEqual(reserved, metadata) ||
      reserved['metadata-log']?.some((entry) =>
        isSameLocation(entry['metadata-file'], metadataLocation))) {
    const [, namespace, name] = reservation.key;
    return { namespace: namespace ? namespace.split('.') : [], name };
  }
}

export async function reclaimableTableReservation(
  rows: readonly Record<string, unknown>[],
  metadata: TableMetadata,
  metadataLocation: string,
  readMetadata: (
    key: UnregisteredTableReservation['key'],
    location: string,
  ) => unknown,
): Promise<UnregisteredTableReservation | undefined> {
  for (const row of rows) {
    if (
      typeof row.catalog_name !== 'string' ||
      typeof row.table_namespace !== 'string' ||
      typeof row.table_name !== 'string' ||
      typeof row.table_location !== 'string' ||
      !isSameLocation(row.table_location, metadata.location)
    ) {
      continue;
    }
    const key: UnregisteredTableReservation['key'] = [
      row.catalog_name, row.table_namespace, row.table_name,
    ];
    const metadataJson = await readMetadata(key, row.table_location);
    if (typeof metadataJson !== 'string') {
      continue;
    }
    const reserved = parseMetadata(metadataJson);
    const uuid = metadata['table-uuid']?.toLowerCase();
    const reservedUuid = reserved['table-uuid']?.toLowerCase();
    // Older v1 metadata can lack a UUID. Use the saved metadata or its log
    // to establish identity in that case.
    if (
      uuid !== undefined
        ? uuid !== reservedUuid
        : !isDeepStrictEqual(reserved, metadata) &&
          !reserved['metadata-log']?.some((entry) =>
            isSameLocation(entry['metadata-file'], metadataLocation)
          )
    ) {
      continue;
    }
    return {
      key,
      location: row.table_location,
      metadataJson,
    };
  }
}
