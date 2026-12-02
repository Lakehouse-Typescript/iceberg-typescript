import { randomUUID } from 'node:crypto';
import { basename, dirname, resolve, sep } from 'node:path';
import { realpathSync } from 'node:fs';
import { catalogError, hasErrorCode } from '../errors.js';
import {
  isRemoteMetastorePath,
  metastoreDirectory,
} from './location.js';

export interface IcebergCatalogProject {
  id: string;
  name: string;
  createdAt: number;
}

export interface IcebergCatalogWarehouse {
  id: string;
  projectId: string;
  name: string;
  status: IcebergCatalogWarehouseStatus;
  /** Root shared by the catalog metadata and warehouse data files. */
  storageLocation: string;
  /** Opaque reference resolved by the host application's secret store. */
  credentialRef?: string;
  /** Stable catalog_name to use when opening a SQL-backed catalog. */
  catalogName: string;
  createdAt: number;
}

export type IcebergCatalogWarehouseStatus = 'active' | 'inactive';

export interface CreateIcebergCatalogProject {
  id?: string;
  name: string;
}

export interface CreateIcebergCatalogWarehouse {
  id?: string;
  projectId: string;
  name: string;
  storageLocation: string | URL;
  credentialRef?: string;
}

export interface IcebergCatalogRegistry {
  createProject(
    project: CreateIcebergCatalogProject,
  ): Promise<IcebergCatalogProject>;
  renameProject(id: string, name: string): Promise<IcebergCatalogProject>;
  listProjects(): Promise<IcebergCatalogProject[]>;
  getProject(id: string): Promise<IcebergCatalogProject | undefined>;
  getProjectByName(name: string): Promise<IcebergCatalogProject | undefined>;
  createWarehouse(
    warehouse: CreateIcebergCatalogWarehouse,
  ): Promise<IcebergCatalogWarehouse>;
  renameWarehouse(id: string, name: string): Promise<IcebergCatalogWarehouse>;
  setWarehouseStatus(
    id: string,
    status: IcebergCatalogWarehouseStatus,
  ): Promise<IcebergCatalogWarehouse>;
  listWarehouses(projectId: string): Promise<IcebergCatalogWarehouse[]>;
  getWarehouse(id: string): Promise<IcebergCatalogWarehouse | undefined>;
  resolveWarehouse(
    reference?: string,
  ): Promise<IcebergCatalogWarehouse | undefined>;
}

export interface NormalizedWarehouseLocation {
  location: string;
  rootKey: string;
}

export function createProjectRecord(
  input: CreateIcebergCatalogProject,
  createdAt = Date.now(),
): IcebergCatalogProject {
  if (!input || typeof input !== 'object') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid project');
  }
  return {
    id: normalizeCatalogId(input.id ?? randomUUID(), 'project ID'),
    name: normalizeCatalogName(input.name, 'project name'),
    createdAt: normalizeCreatedAt(createdAt),
  };
}

export function createWarehouseRecord(
  input: CreateIcebergCatalogWarehouse,
  createdAt = Date.now(),
): IcebergCatalogWarehouse & { storageRootKey: string; nameKey: string } {
  if (!input || typeof input !== 'object') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid warehouse');
  }
  const projectId = normalizeCatalogId(input.projectId, 'project ID');
  const id = normalizeCatalogId(input.id ?? randomUUID(), 'warehouse ID');
  const name = normalizeCatalogName(input.name, 'warehouse name');
  const storage = normalizeWarehouseLocation(input.storageLocation);
  const credentialRef = input.credentialRef;
  if (
    credentialRef !== undefined &&
    (typeof credentialRef !== 'string' || !credentialRef.trim())
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid warehouse credential reference',
    );
  }
  return {
    id,
    projectId,
    name,
    status: 'active',
    nameKey: normalizeNameKey(name),
    storageLocation: storage.location,
    storageRootKey: storage.rootKey,
    ...(credentialRef !== undefined && { credentialRef }),
    catalogName: id,
    createdAt: normalizeCreatedAt(createdAt),
  };
}

export function normalizeCatalogId(value: string, label: string): string {
  if (
    typeof value !== 'string' ||
    !/^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/iu
      .test(value)
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid ' + label);
  }
  return value.toLowerCase();
}

export function normalizeCatalogName(value: string, label: string): string {
  if (
    typeof value !== 'string' ||
    !value.trim() ||
    value !== value.trim() ||
    value.length > 255 ||
    value === '.' ||
    value === '..' ||
    hasForbiddenNameCharacter(value)
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid ' + label);
  }
  return value;
}

export function normalizeNameKey(value: string): string {
  return value.normalize('NFKC').toLowerCase();
}

export function normalizeWarehouseLocation(
  input: string | URL,
): NormalizedWarehouseLocation {
  if (!(typeof input === 'string' || input instanceof URL)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid warehouse location');
  }
  if (typeof input === 'string' && !input.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid warehouse location');
  }
  const source = input instanceof URL ? input : input;
  let location = metastoreDirectory(source, true);
  if (location.length > 4096) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid warehouse location');
  }
  if (!isRemoteMetastorePath(location)) {
    const absolute = canonicalLocalLocation(location);
    location = absolute;
    const components = absolute.split(sep).filter(Boolean);
    return {
      location: absolute,
      rootKey: JSON.stringify(['file', '', ...components]),
    };
  }
  const url = new URL(location);
  const authority = url.username
    ? decodeUriComponent(url.username).toLowerCase() + '@' +
      url.host.toLowerCase()
    : url.host.toLowerCase();
  const components = url.pathname.split('/').filter(Boolean).flatMap((part) =>
    decodeUriComponent(part).split('/').filter(Boolean)
  );
  return {
    location,
    rootKey: JSON.stringify([
      canonicalStorageProtocol(url.protocol),
      authority,
      ...components,
    ]),
  };
}

export function warehouseRootKeysOverlap(
  leftKey: string,
  rightKey: string,
): boolean {
  const left = parseWarehouseRootKey(leftKey);
  const right = parseWarehouseRootKey(rightKey);
  if (
    left.length === 0 ||
    right.length === 0 ||
    left.length < 2 ||
    right.length < 2 ||
    left[0] !== right[0] ||
    left[1] !== right[1]
  ) {
    return false;
  }
  const leftPath = left.slice(2);
  const rightPath = right.slice(2);
  const shorter = leftPath.length <= rightPath.length ? leftPath : rightPath;
  const longer = leftPath.length <= rightPath.length ? rightPath : leftPath;
  return shorter.every((part, index) => longer[index] === part);
}

export function assertWarehouseRootIsAvailable(
  rootKey: string,
  existingRootKeys: readonly string[],
): void {
  if (existingRootKeys.some((existing) =>
    warehouseRootKeysOverlap(rootKey, existing)
  )) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Warehouse storage locations must not overlap',
    );
  }
}

export function normalizeCreatedAt(value: number): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid registry timestamp');
  }
  return value;
}

export function parseWarehouseRootKey(value: string): string[] {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch (cause) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored warehouse location', { cause },
    );
  }
  if (
    !isStringArray(parsed) || parsed.length < 2
  ) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored warehouse location',
    );
  }
  return parsed;
}

function isStringArray(value: unknown): value is string[] {
  if (!Array.isArray(value)) {
    return false;
  }
  const values: unknown[] = value;
  return values.every((part) => typeof part === 'string');
}

function decodeUriComponent(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch (cause) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid warehouse location encoding', { cause },
    );
  }
}

function canonicalLocalLocation(location: string): string {
  let candidate = resolve(location);
  const remainder: string[] = [];
  for (;;) {
    try {
      const canonical = realpathSync(candidate);
      return resolve(canonical, ...remainder.reverse());
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT') && !hasErrorCode(error, 'ENOTDIR')) {
        throw catalogError(
          'INVALID_ARGUMENT',
          'Unable to resolve local warehouse location',
          { cause: error },
        );
      }
      const parent = dirname(candidate);
      if (parent === candidate) {
        return resolve(location);
      }
      remainder.push(basename(candidate));
      candidate = parent;
    }
  }
}

function canonicalStorageProtocol(protocol: string): string {
  switch (protocol.toLowerCase()) {
    case 's3a:':
    case 's3n:':
      return 's3:';
    case 'gs:':
    case 'gcs:':
      return 'gs:';
    case 'abfs:':
    case 'abfss:':
      return 'abfs:';
    case 'wasb:':
    case 'wasbs:':
      return 'wasb:';
    default:
      return protocol.toLowerCase();
  }
}

function hasForbiddenNameCharacter(value: string): boolean {
  for (const character of value) {
    const codePoint = character.codePointAt(0) ?? 0;
    if (
      character === '/' ||
      character === '\\' ||
      codePoint <= 0x1f ||
      codePoint === 0x7f
    ) {
      return true;
    }
  }
  return false;
}
