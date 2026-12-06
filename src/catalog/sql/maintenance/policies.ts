import { createHash, randomUUID } from 'node:crypto';
import { catalogError, IcebergError } from '../../errors.js';
import { isValidPageSize } from '../../page-size.js';
import { nonNegativeSafeInteger } from '../values.js';
import { isRecord } from '../../../metadata/schema/values.js';
import { metastoreIdentifiers } from '../catalog/identifiers.js';
import {
  catalogPage,
  decodeCatalogPageToken,
} from '../pagination/page-token.js';
import type { Namespace, TableIdentifier } from '../../types.js';

export type CatalogMaintenancePolicyType =
  | 'system.snapshot-expiry'
  | 'system.orphan-file-removal'
  | 'system.data-compaction'
  | 'system.manifest-rewrite'
  | 'system.position-delete-rewrite'
  | 'system.equality-delete-conversion'
  | 'system.dangling-delete-removal';

export type CatalogMaintenancePolicyScope =
  | { type: 'warehouse' }
  | { type: 'namespace'; namespace: Namespace }
  | { type: 'table'; identifier: TableIdentifier };

export type CatalogMaintenancePolicyValue = string | number | boolean;

export interface CatalogMaintenancePolicyContent {
  version: '1';
  enabled: boolean;
  config: Readonly<Record<string, CatalogMaintenancePolicyValue>>;
}

export interface CatalogMaintenancePolicy {
  id: string;
  type: CatalogMaintenancePolicyType;
  scope: CatalogMaintenancePolicyScope;
  content: CatalogMaintenancePolicyContent;
  updatedAt: number;
}

export interface CatalogApplicableMaintenancePolicy {
  type: CatalogMaintenancePolicyType;
  enabled: boolean;
  config: Readonly<Record<string, CatalogMaintenancePolicyValue>>;
  appliedAt: CatalogMaintenancePolicyScope['type'];
  policyId: string;
  updatedAt: number;
}

export interface PreparedMaintenancePolicy {
  type: CatalogMaintenancePolicyType;
  scopeKey: string;
  scopeJson: string;
  policyJson: string;
  updatedAt: number;
}

export interface CatalogMaintenancePolicyPage {
  values: readonly CatalogMaintenancePolicy[];
  nextPageToken: string | null;
}

export interface CatalogMaintenancePolicyPageOptions {
  pageToken: string;
  pageSize: number;
}

export interface CatalogMaintenancePolicyStore {
  putMaintenancePolicy(
    type: CatalogMaintenancePolicyType,
    scope: CatalogMaintenancePolicyScope,
    content: CatalogMaintenancePolicyContent,
  ): Promise<CatalogMaintenancePolicy>;
  getMaintenancePolicy(
    type: CatalogMaintenancePolicyType,
    scope: CatalogMaintenancePolicyScope,
  ): Promise<CatalogMaintenancePolicy | undefined> |
    CatalogMaintenancePolicy | undefined;
  deleteMaintenancePolicy(
    type: CatalogMaintenancePolicyType,
    scope: CatalogMaintenancePolicyScope,
  ): Promise<boolean> | boolean;
  listMaintenancePoliciesPage(
    options: CatalogMaintenancePolicyPageOptions,
  ): Promise<CatalogMaintenancePolicyPage> | CatalogMaintenancePolicyPage;
  getApplicableMaintenancePolicies(
    scope: CatalogMaintenancePolicyScope,
  ): Promise<readonly CatalogApplicableMaintenancePolicy[]> |
    readonly CatalogApplicableMaintenancePolicy[];
}

export const defaultMaintenancePolicyPageSize = 100;
export const minimumMaintenanceIntervalMs = 60_000;
export const minimumSafeMaintenanceAgeMs = 24 * 60 * 60 * 1000;
export const defaultSnapshotExpirationAgeMs = 5 * 24 * 60 * 60 * 1000;
export const defaultOrphanFileAgeMs = 7 * 24 * 60 * 60 * 1000;
export const defaultMaintenanceIntervalMs = 24 * 60 * 60 * 1000;

const maxPolicyPageSize = 1000;
const identifierTools = metastoreIdentifiers('SQLite');

export function normalizeMaintenancePolicyType(
  value: unknown,
): CatalogMaintenancePolicyType {
  if (
    value === 'system.snapshot-expiry' ||
    value === 'system.orphan-file-removal' ||
    value === 'system.data-compaction' ||
    value === 'system.manifest-rewrite' ||
    value === 'system.position-delete-rewrite' ||
    value === 'system.equality-delete-conversion' ||
    value === 'system.dangling-delete-removal'
  ) {
    return value;
  }
  throw catalogError(
    'INVALID_ARGUMENT', 'Invalid maintenance policy type',
  );
}

export function normalizeMaintenancePolicyScope(
  value: unknown,
): CatalogMaintenancePolicyScope {
  const record = asRecord(value, 'maintenance policy scope');
  if (record.type === 'warehouse') {
    return { type: 'warehouse' };
  }
  if (record.type === 'namespace') {
    const namespace = normalizeNamespace(record.namespace);
    identifierTools.namespaceName(namespace);
    return { type: 'namespace', namespace };
  }
  if (record.type === 'table') {
    const identifier = normalizeIdentifier(record.identifier);
    identifierTools.objectKey('catalog', identifier);
    return { type: 'table', identifier };
  }
  throw catalogError(
    'INVALID_ARGUMENT', 'Invalid maintenance policy scope',
  );
}

export function normalizeMaintenancePolicyContent(
  type: CatalogMaintenancePolicyType,
  value: unknown,
): CatalogMaintenancePolicyContent {
  const record = asRecord(value, 'maintenance policy');
  if (record.version !== '1' || typeof record.enabled !== 'boolean') {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid maintenance policy version or enabled flag',
    );
  }
  const rawConfig = record.config === undefined ? {} : record.config;
  const config = asRecord(rawConfig, 'maintenance policy config');
  validateConfig(type, config);
  const normalizedConfig: Record<string, CatalogMaintenancePolicyValue> = {};
  for (const [key, item] of Object.entries(config)) {
    if (
      typeof item !== 'string' && typeof item !== 'number' &&
      typeof item !== 'boolean'
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid maintenance policy setting ' + key,
      );
    }
    normalizedConfig[key] = item;
  }
  return {
    version: '1',
    enabled: record.enabled,
    config: normalizedConfig,
  };
}

export function maintenancePolicyScopeKey(
  scope: CatalogMaintenancePolicyScope,
): string {
  return JSON.stringify(normalizeMaintenancePolicyScope(scope));
}

export function maintenancePolicyScopeHash(
  scope: CatalogMaintenancePolicyScope,
): string {
  return createHash('sha256')
    .update(maintenancePolicyScopeKey(scope))
    .digest('hex');
}

export function applicableMaintenancePolicyScopeHashes(
  scope: CatalogMaintenancePolicyScope,
): string[] {
  return applicablePolicyScopeKeys(scope).map((key) =>
    createHash('sha256').update(key).digest('hex')
  );
}

export function newMaintenancePolicyId(): string {
  return randomUUID();
}

export function prepareMaintenancePolicy(
  rawType: CatalogMaintenancePolicyType,
  rawScope: CatalogMaintenancePolicyScope,
  rawContent: CatalogMaintenancePolicyContent,
): PreparedMaintenancePolicy {
  const type = normalizeMaintenancePolicyType(rawType);
  const scope = normalizeMaintenancePolicyScope(rawScope);
  const content = normalizeMaintenancePolicyContent(type, rawContent);
  const scopeJson = JSON.stringify(scope);
  const scopeKey = maintenancePolicyScopeHash(scope);
  const updatedAt = Date.now();
  const policyJson = JSON.stringify(content);
  return { type, scopeKey, scopeJson, policyJson, updatedAt };
}

export function maintenancePolicyRow(
  row: Record<string, unknown>,
): CatalogMaintenancePolicy {
  const type = normalizeMaintenancePolicyType(row.policy_type);
  const scope = parseStoredScope(row.scope_json);
  const content = parseStoredContent(row.policy_json, type);
  const updatedAt = safeTimestamp(row.updated_at_ms, 'policy update time');
  const id = storedString(row.policy_id, 'policy ID');
  if (!/^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/iu
    .test(id)) {
    throw catalogError('INVALID_METADATA', 'Invalid maintenance policy ID');
  }
  return { id, type, scope, content, updatedAt };
}

export function maintenancePolicyPage(
  rows: readonly Record<string, unknown>[],
  options: CatalogMaintenancePolicyPageOptions,
  scope: string,
): CatalogMaintenancePolicyPage {
  return catalogPage(
    rows.map(maintenancePolicyRow),
    options.pageSize,
    scope,
    (policy) => policy.id,
  );
}

export function validateMaintenancePolicyPageOptions(
  options: CatalogMaintenancePolicyPageOptions,
  catalogName: string,
): { after: string; scope: string } {
  if (
    !options || typeof options.pageToken !== 'string' ||
    !isValidPageSize(options.pageSize, maxPolicyPageSize)
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid maintenance policy page request',
    );
  }
  const scope = JSON.stringify([catalogName, 'maintenance-policies']);
  return {
    after: decodeCatalogPageToken(options.pageToken, scope) ?? '',
    scope,
  };
}

export function applicablePolicyScopeKeys(
  scope: CatalogMaintenancePolicyScope,
): string[] {
  const normalized = normalizeMaintenancePolicyScope(scope);
  const keys = [maintenancePolicyScopeKey({ type: 'warehouse' })];
  if (normalized.type === 'warehouse') {
    return keys;
  }
  const namespace = normalized.type === 'namespace'
    ? normalized.namespace
    : normalized.identifier.namespace;
  const namespaceKeys = namespace.map((_, index) =>
    maintenancePolicyScopeKey({
      type: 'namespace',
      namespace: namespace.slice(0, index + 1),
    })
  );
  if (normalized.type === 'namespace') {
    return [...keys, ...namespaceKeys];
  }
  return [
    ...keys,
    ...namespaceKeys,
    maintenancePolicyScopeKey(normalized),
  ];
}

export function resolveApplicablePolicies(
  policies: readonly CatalogMaintenancePolicy[],
  scope: CatalogMaintenancePolicyScope,
): readonly CatalogApplicableMaintenancePolicy[] {
  const keys = applicablePolicyScopeKeys(scope);
  const rank = new Map(keys.map((key, index) => [key, index]));
  const applicable = policies
    .filter((policy) => rank.has(maintenancePolicyScopeKey(policy.scope)))
    .toSorted((left, right) =>
      (rank.get(maintenancePolicyScopeKey(left.scope)) ?? 0) -
      (rank.get(maintenancePolicyScopeKey(right.scope)) ?? 0),
    );
  const resolved = new Map<
    CatalogMaintenancePolicyType,
    CatalogApplicableMaintenancePolicy
  >();
  for (const policy of applicable) {
    const previous = resolved.get(policy.type);
    resolved.set(policy.type, {
      type: policy.type,
      enabled: policy.content.enabled,
      config: {
        ...previous?.config,
        ...policy.content.config,
      },
      appliedAt: policy.scope.type,
      policyId: policy.id,
      updatedAt: Math.max(previous?.updatedAt ?? 0, policy.updatedAt),
    });
  }
  return [...resolved.values()];
}

function validateConfig(
  type: CatalogMaintenancePolicyType,
  config: Record<string, unknown>,
): void {
  const keys = allowedConfigKeys(type);
  for (const [key, value] of Object.entries(config)) {
    if (!keys.has(key)) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Unknown maintenance policy setting ' + key,
      );
    }
    validateConfigValue(key, value, config);
  }
}

const booleanSettings = new Set([
  'clean-expired-metadata',
  'disable-min-age-check',
  'dry-run',
  'refresh-statistics',
  'rewrite-all',
]);

const choiceSettings = new Map<string, ReadonlySet<unknown>>([
  ['content', new Set(['data', 'deletes', 'all'])],
  ['rewrite-job-order', new Set([
    'none', 'bytes-asc', 'bytes-desc', 'files-asc', 'files-desc',
  ])],
]);

function validateConfigValue(
  key: string,
  value: unknown,
  config: Readonly<Record<string, unknown>>,
): void {
  if (booleanSettings.has(key)) {
    if (typeof value !== 'boolean') {
      throw invalidSetting(key);
    }
    return;
  }
  if (key === 'cleanup-level') {
    if (typeof value !== 'string' || !validCleanupLevel(value)) {
      throw invalidSetting(key);
    }
    return;
  }
  const choices = choiceSettings.get(key);
  if (choices) {
    if (!choices.has(value)) {
      throw invalidSetting(key);
    }
    return;
  }
  validateNumericSetting(key, value, config);
}

function validateNumericSetting(
  key: string,
  value: unknown,
  config: Readonly<Record<string, unknown>>,
): asserts value is number {
  if (
    typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1
  ) {
    throw invalidSetting(key);
  }
  if (key === 'interval-ms' && value < minimumMaintenanceIntervalMs) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Maintenance interval must be at least 1 minute',
    );
  }
  if (
    (key === 'max-snapshot-age-ms' || key === 'older-than-ms') &&
    value < minimumSafeMaintenanceAgeMs &&
    config['disable-min-age-check'] !== true
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Maintenance retention must be at least 24 hours',
    );
  }
}

function invalidSetting(key: string): Error {
  return catalogError(
    'INVALID_ARGUMENT', 'Invalid maintenance policy setting ' + key,
  );
}

function allowedConfigKeys(
  type: CatalogMaintenancePolicyType,
): ReadonlySet<string> {
  switch (type) {
    case 'system.snapshot-expiry':
      return new Set([
        'interval-ms',
        'max-snapshot-age-ms',
        'min-snapshots-to-keep',
        'disable-min-age-check',
        'clean-expired-metadata',
        'cleanup-level',
      ]);
    case 'system.orphan-file-removal':
      return new Set([
        'interval-ms',
        'older-than-ms',
        'dry-run',
        'disable-min-age-check',
      ]);
    case 'system.data-compaction':
      return new Set([
        'interval-ms',
        'target-file-size-bytes',
        'min-input-files',
        'max-files-to-rewrite',
      ]);
    case 'system.manifest-rewrite':
      return new Set([
        'interval-ms',
        'target-size-bytes',
        'content',
        'refresh-statistics',
      ]);
    case 'system.position-delete-rewrite':
      return new Set([
        'interval-ms',
        'min-input-files',
        'max-files-to-rewrite',
        'rewrite-all',
        'rewrite-job-order',
      ]);
    case 'system.equality-delete-conversion':
    case 'system.dangling-delete-removal':
      return new Set(['interval-ms']);
  }
}

function parseStoredScope(value: unknown): CatalogMaintenancePolicyScope {
  try {
    return normalizeMaintenancePolicyScope(JSON.parse(storedString(
      value, 'policy scope',
    )));
  } catch (cause) {
    if (cause instanceof IcebergError) {
      throw cause;
    }
    throw catalogError(
      'INVALID_METADATA', 'Invalid stored maintenance policy scope', { cause },
    );
  }
}

function parseStoredContent(
  value: unknown,
  type: CatalogMaintenancePolicyType,
): CatalogMaintenancePolicyContent {
  try {
    return normalizeMaintenancePolicyContent(
      type,
      JSON.parse(storedString(value, 'policy content')),
    );
  } catch (cause) {
    if (cause instanceof IcebergError) {
      throw cause;
    }
    throw catalogError(
      'INVALID_METADATA', 'Invalid stored maintenance policy', { cause },
    );
  }
}

function normalizeNamespace(value: unknown): Namespace {
  if (!Array.isArray(value)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid policy namespace');
  }
  const entries: unknown[] = value;
  const namespace: string[] = [];
  for (const entry of entries) {
    if (typeof entry !== 'string') {
      throw catalogError('INVALID_ARGUMENT', 'Invalid policy namespace');
    }
    namespace.push(entry);
  }
  return namespace;
}

function normalizeIdentifier(value: unknown): TableIdentifier {
  const record = asRecord(value, 'policy table identifier');
  return {
    namespace: normalizeNamespace(record.namespace),
    name: inputString(record.name, 'policy table name'),
  };
}

function inputString(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid ' + label);
  }
  return value;
}

function asRecord(value: unknown, label: string): Record<string, unknown> {
  if (!isRecord(value)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid ' + label);
  }
  return value;
}

function storedString(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value) {
    throw catalogError('INVALID_METADATA', 'Invalid ' + label);
  }
  return value;
}

function safeTimestamp(value: unknown, label: string): number {
  return nonNegativeSafeInteger(value, label);
}

function validCleanupLevel(value: string): boolean {
  return value === 'none' || value === 'metadata-only' || value === 'all';
}
