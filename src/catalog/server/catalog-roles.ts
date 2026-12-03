import { catalogError } from '../errors.js';
import { isRecord } from '../../metadata/schema/values.js';

const maxCatalogRoleIdLength = 256;
const maxIdentityRoleIdLength = 1024;
const maxCatalogRoleProperties = 1000;
const maxCatalogRolePropertyLength = 10_000;

export function normalizeCatalogRoleReference(
  catalogId: string,
  roleId: string,
): { catalogId: string; roleId: string } {
  if (typeof catalogId !== 'string' || !catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid role catalog ID');
  }
  return { catalogId, roleId: normalizeCatalogRoleId(roleId) };
}

export function normalizeCatalogRoleId(value: string): string {
  if (
    typeof value !== 'string' || !value.trim() ||
    value.length > maxCatalogRoleIdLength || value.trim() !== value
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid catalog role ID');
  }
  return value;
}

export function normalizeIdentityRoleId(value: string): string {
  if (
    typeof value !== 'string' || !value.trim() ||
    value.length > maxIdentityRoleIdLength || value.trim() !== value
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid identity role ID');
  }
  return value;
}

export function normalizeCatalogRoleProperties(
  value: unknown,
): Record<string, string> {
  if (!isRecord(value)) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid catalog role properties',
    );
  }
  const entries = Object.entries(value);
  if (entries.length > maxCatalogRoleProperties) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Too many catalog role properties',
    );
  }
  const normalizedEntries: [string, string][] = [];
  for (const [key, item] of entries) {
    if (
      !key.trim() || key.trim() !== key || key.length > 255 ||
      typeof item !== 'string' || item.length > maxCatalogRolePropertyLength
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid catalog role properties',
      );
    }
    normalizedEntries.push([key, item]);
  }
  return Object.fromEntries(normalizedEntries);
}

export function normalizeCatalogRoleVersion(value: number): number {
  if (
    !Number.isSafeInteger(value) || value < 1 ||
    value >= Number.MAX_SAFE_INTEGER
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid catalog role version');
  }
  return value;
}
