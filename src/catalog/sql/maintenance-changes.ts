import { catalogError } from '../errors.js';
import { string } from '../../metadata/values.js';
import type { TableIdentifier } from '../types.js';
import {
  normalizeMaintenancePolicyScope,
} from './maintenance-policies.js';
import type { CatalogMaintenancePolicyScope } from './maintenance-policies.js';

export type CatalogMaintenanceChange =
  | { id: number; type: 'table'; identifier: TableIdentifier }
  | { id: number; type: 'table-deleted'; identifier: TableIdentifier }
  | { id: number; type: 'policy'; scope: CatalogMaintenancePolicyScope };

export interface CatalogMaintenanceChangePage {
  values: readonly CatalogMaintenanceChange[];
  nextChangeId: number | null;
}

export interface CatalogMaintenanceChangePageOptions {
  afterChangeId: number;
  pageSize: number;
  signal?: AbortSignal;
}

export interface CatalogMaintenanceChangeStore {
  listMaintenanceChangesPage(
    options: CatalogMaintenanceChangePageOptions,
  ): Promise<CatalogMaintenanceChangePage> | CatalogMaintenanceChangePage;
  markMaintenanceChangesProcessed(
    changeIds: readonly number[],
  ): Promise<void> | void;
}

export const defaultMaintenanceChangePageSize = 500;

const maximumPageSize = 1000;

export function validateMaintenanceChangePageOptions(
  options: CatalogMaintenanceChangePageOptions,
): void {
  if (
    !options || !Number.isSafeInteger(options.afterChangeId) ||
    options.afterChangeId < 0 || !Number.isSafeInteger(options.pageSize) ||
    options.pageSize < 1 || options.pageSize > maximumPageSize
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid maintenance change page request',
    );
  }
  options.signal?.throwIfAborted();
}

export function maintenanceChangeId(value: unknown): number {
  let numeric: number;
  if (typeof value === 'bigint' || typeof value === 'string') {
    numeric = Number(value);
  } else if (typeof value === 'number') {
    numeric = value;
  } else {
    throw catalogError(
      'INVALID_METADATA', 'Invalid maintenance change ID',
    );
  }
  if (!Number.isSafeInteger(numeric) || numeric < 0) {
    throw catalogError(
      'INVALID_METADATA', 'Invalid maintenance change ID',
    );
  }
  return numeric;
}

export function maintenanceChangeRow(
  row: Record<string, unknown>,
): CatalogMaintenanceChange {
  const id = maintenanceChangeId(row.change_id);
  const type = string(row.change_type, 'maintenance change type');
  if (type === 'table' || type === 'table-deleted') {
    const namespaceName = string(
      row.table_namespace, 'maintenance table namespace',
    );
    const namespace = namespaceName ? namespaceName.split('.') : [];
    const identifier: TableIdentifier = {
      namespace,
      name: string(row.table_name, 'maintenance table name'),
    };
    const scope = normalizeMaintenancePolicyScope({
      type: 'table',
      identifier,
    });
    if (scope.type !== 'table') {
      throw catalogError(
        'INVALID_METADATA', 'Invalid maintenance table change',
      );
    }
    return { id, type, identifier: scope.identifier };
  }
  if (type === 'policy') {
    const scopeJson = string(row.scope_json, 'maintenance policy scope');
    let parsed: unknown;
    try {
      parsed = JSON.parse(scopeJson);
    } catch (cause) {
      throw catalogError(
        'INVALID_METADATA', 'Invalid maintenance policy scope', { cause },
      );
    }
    return { id, type, scope: normalizeMaintenancePolicyScope(parsed) };
  }
  throw catalogError(
    'INVALID_METADATA', 'Invalid maintenance change type',
  );
}

export function maintenanceChangePage(
  rows: readonly Record<string, unknown>[],
  pageSize: number,
): CatalogMaintenanceChangePage {
  const values = rows.slice(0, pageSize).map(maintenanceChangeRow);
  const nextChangeId = rows.length > pageSize
    ? values.at(-1)?.id ?? null
    : null;
  return { values, nextChangeId };
}
