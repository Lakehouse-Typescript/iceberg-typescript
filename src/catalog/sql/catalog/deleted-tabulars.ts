import { catalogError } from '../../errors.js';
import { isValidPageSize } from '../../page-size.js';
import { nonNegativeSafeInteger } from '../values.js';
import { string } from '../../../metadata/schema/values.js';
import type {
  CatalogTabularType,
  DeletedCatalogTabular,
  Namespace,
} from '../../types.js';
import {
  catalogPage,
  decodeCatalogPageToken,
} from '../pagination/page-token.js';

export interface DeletedTabularPageOptions {
  catalogName: string;
  pageToken: string;
  pageSize: number;
}

export function validateDeletedTabularPageOptions(
  options: DeletedTabularPageOptions,
): void {
  if (
    typeof options.catalogName !== 'string' ||
    !options.catalogName.trim() || typeof options.pageToken !== 'string' ||
    !isValidPageSize(options.pageSize, 1000)
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid deleted tabular page request',
    );
  }
}

export function deletedTabularPage(
  rows: readonly Record<string, unknown>[],
  options: DeletedTabularPageOptions,
): {
  values: readonly DeletedCatalogTabular[];
  nextPageToken: string | null;
} {
  const scope = JSON.stringify([options.catalogName, 'deleted-tabulars']);
  return catalogPage(
    rows.map(deletedTabularRow),
    options.pageSize,
    scope,
    (value) => value.id,
  );
}

export function deletedTabularCursor(
  options: DeletedTabularPageOptions,
): string | undefined {
  return decodeCatalogPageToken(
    options.pageToken,
    JSON.stringify([options.catalogName, 'deleted-tabulars']),
  );
}

export function deletedTabularRow(
  row: Record<string, unknown>,
): DeletedCatalogTabular {
  const type = string(row.object_type, 'deleted object type').toLowerCase();
  const id = string(row.deleted_id, 'deleted object ID');
  const name = string(row.table_name, 'deleted object name');
  const namespace = deletedTabularNamespace(row.namespace_json);
  const deletedAt = deletedTabularTimestamp(
    row.deleted_at_ms, 'deletion time',
  );
  const expiresAt = deletedTabularTimestamp(
    row.expires_at_ms, 'expiration time',
  );
  const metadataLocation = typeof row.metadata_location === 'string'
    ? row.metadata_location
    : undefined;
  const location = typeof row.table_location === 'string'
    ? row.table_location
    : undefined;
  if (
    !isTabularType(type) ||
    !/^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/iu
      .test(id) ||
    expiresAt <= deletedAt
  ) {
    throw catalogError(
      'INVALID_METADATA', 'Invalid deleted catalog object',
    );
  }
  return {
    id,
    type,
    identifier: { namespace, name },
    ...(location !== undefined && { location }),
    ...(metadataLocation !== undefined && { metadataLocation }),
    deletedAt,
    expiresAt,
  };
}

export function deletedTabularRecord(input: {
  id: string;
  type: CatalogTabularType;
  identifier: DeletedCatalogTabular['identifier'];
  location?: string;
  metadataLocation: string;
  deletedAt: number;
  expiresAt: number;
}): DeletedCatalogTabular {
  return {
    id: input.id,
    type: input.type,
    identifier: structuredClone(input.identifier),
    ...(input.location !== undefined && { location: input.location }),
    metadataLocation: input.metadataLocation,
    deletedAt: input.deletedAt,
    expiresAt: input.expiresAt,
  };
}

export function tabularType(value: unknown): CatalogTabularType {
  if (value === 'table' || value === 'view') {
    return value;
  }
  throw catalogError('INVALID_ARGUMENT', 'Invalid tabular type');
}

export function deletionTimes(
  expiresAt: number,
  deletedAt = Date.now(),
): { deletedAt: number; expiresAt: number } {
  if (
    !Number.isSafeInteger(deletedAt) || deletedAt < 0 ||
    !Number.isSafeInteger(expiresAt) || expiresAt <= deletedAt
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid deletion retention');
  }
  return { deletedAt, expiresAt };
}

export function deletedTabularNamespace(value: unknown): Namespace {
  const encoded = string(value, 'deleted object namespace');
  let parsed: unknown;
  try {
    parsed = JSON.parse(encoded);
  } catch (cause) {
    throw catalogError(
      'INVALID_METADATA', 'Invalid deleted object namespace', { cause },
    );
  }
  if (!Array.isArray(parsed)) {
    throw catalogError(
      'INVALID_METADATA', 'Invalid deleted object namespace',
    );
  }
  const entries: unknown[] = parsed;
  const namespace: string[] = [];
  for (const entry of entries) {
    if (typeof entry !== 'string' || !entry) {
      throw catalogError(
        'INVALID_METADATA', 'Invalid deleted object namespace',
      );
    }
    namespace.push(entry);
  }
  return namespace;
}

export function deletedTabularTimestamp(
  value: unknown,
  label: string,
): number {
  return nonNegativeSafeInteger(value, label);
}

function isTabularType(value: string): value is CatalogTabularType {
  return value === 'table' || value === 'view';
}
