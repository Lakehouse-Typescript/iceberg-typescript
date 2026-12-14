import { IcebergError } from '../../errors.js';
import { isDataFormat } from '../../io/files/formats.js';
import { FileContent } from '../../manifests/wire.js';
import type {
  CompactionClustering,
  CompactionGroupResult,
  CompactionPlan,
} from './index.js';
import type { DataFileDescriptor } from '../../write/append/index.js';
import type { DeleteFileReference } from '../../write/file-delta/index.js';
import {
  parseCompactionPayload,
  serializeCompactionPayload,
} from './wire.js';

export function serializeCompactionPlan(plan: CompactionPlan): string {
  if (!isCompactionPlan(plan)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid compaction plan');
  }
  return serializeCompactionPayload('plan', plan);
}

export function parseCompactionPlan(source: string): CompactionPlan {
  const value = parseCompactionPayload(source, 'plan');
  if (!isCompactionPlan(value)) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid distributed compaction plan',
    );
  }
  return value;
}

export function serializeCompactionGroupResult(
  result: CompactionGroupResult,
): string {
  if (!isCompactionGroupResult(result)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid compaction group result',
    );
  }
  return serializeCompactionPayload('result', result);
}

export function parseCompactionGroupResult(
  source: string,
): CompactionGroupResult {
  const value = parseCompactionPayload(source, 'result');
  if (!isCompactionGroupResult(value)) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid distributed compaction result',
    );
  }
  return value;
}

export function assertCompactionPlanValid(plan: CompactionPlan): void {
  if (!isCompactionPlan(plan)) {
    throw new IcebergError('INVALID_METADATA', 'Invalid compaction plan');
  }
}

export function assertCompactionGroupResultValid(
  result: CompactionGroupResult,
): void {
  if (!isCompactionGroupResult(result)) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid compaction group result',
    );
  }
}

interface PlanPayload {
  planId: string;
  tableUuid?: string;
  tableLocation: string;
  metadataLocation?: string;
  metadataUpdatedMs: bigint;
  branch: string;
  snapshotId: bigint | null;
  clustering?: CompactionClustering;
  outputSpecId: number;
  targetFileSizeBytes: bigint;
  deleteFilesToRemove: DeleteFileReference[];
  groups: CompactionPlan['groups'];
  inputFiles: number;
  inputBytes: bigint;
  skippedFiles: number;
  removedDeleteFiles: number;
}

interface GroupResultPayload {
  planId: string;
  groupId: number;
  snapshotId: bigint | null;
  outputSpecId: number;
  inputPaths: string[];
  inputBytes: bigint;
  addedFiles: DataFileDescriptor[];
  createdFiles: string[];
  outputBytes: bigint;
}

function isCompactionPlan(value: unknown): value is CompactionPlan {
  if (!isPlanPayload(value)) {
    return false;
  }
  const ids = new Set<number>();
  const paths = new Set<string>();
  let totalBytes = 0n;
  let totalFiles = 0;
  for (const group of value.groups) {
    const groupPaths = new Set(group.paths);
    if (
      ids.has(group.id) || groupPaths.size !== group.paths.length ||
      group.paths.some((path) => paths.has(path))
    ) {
      return false;
    }
    ids.add(group.id);
    totalBytes += group.inputBytes;
    totalFiles += group.paths.length;
    for (const path of group.paths) {
      paths.add(path);
    }
  }
  return value.inputBytes === totalBytes && value.inputFiles === totalFiles &&
    value.removedDeleteFiles === value.deleteFilesToRemove.length &&
    (value.snapshotId !== null || value.groups.length === 0) &&
    (value.groups.length > 0 || value.deleteFilesToRemove.length === 0);
}

function isPlanPayload(value: unknown): value is PlanPayload {
  if (!isRecord(value)) {
    return false;
  }
  return isPlanIdentity(value) && isPlanCounts(value) &&
    isPlanGroups(value.groups) &&
    isDeleteFileReferences(value.deleteFilesToRemove);
}

function isPlanIdentity(value: Record<string, unknown>): boolean {
  return typeof value.planId === 'string' && !!value.planId &&
    typeof value.tableLocation === 'string' && !!value.tableLocation &&
    (value.metadataLocation === undefined ||
      (typeof value.metadataLocation === 'string' &&
        !!value.metadataLocation)) &&
    (value.tableUuid === undefined || typeof value.tableUuid === 'string') &&
    typeof value.metadataUpdatedMs === 'bigint' &&
    value.metadataUpdatedMs >= 0n &&
    typeof value.branch === 'string' && !!value.branch &&
    (value.snapshotId === null || typeof value.snapshotId === 'bigint') &&
    (value.clustering === undefined || isClustering(value.clustering)) &&
    typeof value.outputSpecId === 'number' &&
    Number.isSafeInteger(value.outputSpecId) && value.outputSpecId >= 0 &&
    typeof value.targetFileSizeBytes === 'bigint' &&
    value.targetFileSizeBytes > 0n;
}

function isClustering(value: unknown): value is CompactionClustering {
  if (!isRecord(value) || !isArray(value.columns) || !value.columns.length) {
    return false;
  }
  if (value.strategy !== 'z-order' && value.strategy !== 'hilbert') {
    return false;
  }
  return value.columns.every((column) =>
    typeof column === 'string'
      ? column.length > 0
      : isNonEmptyStringArray(column)
  );
}

function isPlanCounts(value: Record<string, unknown>): boolean {
  return typeof value.inputFiles === 'number' &&
    Number.isSafeInteger(value.inputFiles) && value.inputFiles >= 0 &&
    typeof value.inputBytes === 'bigint' && value.inputBytes >= 0n &&
    typeof value.skippedFiles === 'number' &&
    Number.isSafeInteger(value.skippedFiles) && value.skippedFiles >= 0 &&
    typeof value.removedDeleteFiles === 'number' &&
    Number.isSafeInteger(value.removedDeleteFiles) &&
    value.removedDeleteFiles >= 0;
}

function isPlanGroups(value: unknown): value is CompactionPlan['groups'] {
  if (!isArray(value)) {
    return false;
  }
  for (const group of value) {
    if (!isPlanGroup(group)) {
      return false;
    }
  }
  return true;
}

function isPlanGroup(
  value: unknown,
): value is CompactionPlan['groups'][number] {
  return isRecord(value) && typeof value.id === 'number' &&
    Number.isSafeInteger(value.id) && value.id >= 0 &&
    typeof value.inputBytes === 'bigint' && value.inputBytes >= 0n &&
    isNonEmptyStringArray(value.paths);
}

function isDeleteFileReferences(
  value: unknown,
): value is DeleteFileReference[] {
  return isArray(value) && value.every(isDeleteFileReference);
}

function isDeleteFileReference(value: unknown): value is DeleteFileReference {
  if (typeof value === 'string') {
    return value.length > 0;
  }
  if (!isRecord(value) || typeof value.path !== 'string' || !value.path) {
    return false;
  }
  const offset = value.contentOffset;
  return (typeof offset === 'bigint' && offset >= 0n) ||
    (typeof offset === 'number' && Number.isSafeInteger(offset) && offset >= 0);
}

function isCompactionGroupResult(
  value: unknown,
): value is CompactionGroupResult {
  return isGroupResultPayload(value) && hasValidResultOutputs(value);
}

function hasValidResultOutputs(result: GroupResultPayload): boolean {
  const filePaths = new Set<string>();
  let outputBytes = 0n;
  for (const file of result.addedFiles) {
    if (!isDataFileDescriptor(file) || filePaths.has(file.path)) {
      return false;
    }
    filePaths.add(file.path);
    outputBytes += BigInt(file.fileSize);
  }
  const createdPaths = new Set(result.createdFiles);
  return outputBytes === result.outputBytes &&
    createdPaths.size === result.createdFiles.length &&
    createdPaths.size === filePaths.size &&
    [...createdPaths].every((path) => filePaths.has(path));
}

function isGroupResultPayload(value: unknown): value is GroupResultPayload {
  if (!isRecord(value)) {
    return false;
  }
  return typeof value.planId === 'string' && !!value.planId &&
    typeof value.groupId === 'number' &&
    Number.isSafeInteger(value.groupId) && value.groupId >= 0 &&
    (value.snapshotId === null || typeof value.snapshotId === 'bigint') &&
    typeof value.outputSpecId === 'number' &&
    Number.isSafeInteger(value.outputSpecId) && value.outputSpecId >= 0 &&
    isStringArray(value.inputPaths) &&
    typeof value.inputBytes === 'bigint' && value.inputBytes >= 0n &&
    isArray(value.addedFiles) && isStringArray(value.createdFiles) &&
    typeof value.outputBytes === 'bigint' && value.outputBytes >= 0n;
}

function isDataFileDescriptor(value: unknown): value is DataFileDescriptor {
  return isRecord(value) && typeof value.path === 'string' && !!value.path &&
    value.content === FileContent.Data && typeof value.format === 'string' &&
    isDataFormat(value.format) && isLongLike(value.fileSize) &&
    value.fileSize >= 0 && isLongLike(value.recordCount) &&
    value.recordCount >= 0 && isOptionalPartition(value.partition) &&
    isOptionalInteger(value.specId) && isOptionalInteger(value.sortOrderId) &&
    isOptionalByteArray(value.keyMetadata) &&
    isOptionalLongArray(value.splitOffsets) &&
    isOptionalMap(value.columnSizes, isNonNegativeLong) &&
    isOptionalMap(value.valueCounts, isNonNegativeLong) &&
    isOptionalMap(value.nullCounts, isNonNegativeLong) &&
    isOptionalMap(value.nanCounts, isNonNegativeLong) &&
    isOptionalMap(value.totalBytes, isNonNegativeLong) &&
    isOptionalMap(value.lowerBounds, isByteArrayValue) &&
    isOptionalMap(value.upperBounds, isByteArrayValue) &&
    value.columnFiles === undefined && value.deletionVector === undefined;
}

function isLongLike(value: unknown): value is bigint | number {
  return typeof value === 'bigint' ||
    (typeof value === 'number' && Number.isSafeInteger(value));
}

function isOptionalMap<Value>(
  value: unknown,
  isValue: (candidate: unknown) => candidate is Value,
): boolean {
  if (value === undefined || value === null) {
    return true;
  }
  if (!isMap(value)) {
    return false;
  }
  for (const [key, item] of value) {
    if (
      typeof key !== 'number' || !Number.isSafeInteger(key) || key <= 0 ||
      !isValue(item)
    ) {
      return false;
    }
  }
  return true;
}

function isOptionalByteArray(value: unknown): boolean {
  return value === undefined || value === null || isByteArrayValue(value);
}

function isOptionalPartition(value: unknown): boolean {
  return value === undefined || (isRecord(value) && isPlainRecord(value));
}

function isOptionalInteger(value: unknown): boolean {
  return value === undefined || value === null ||
    (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0);
}

function isOptionalLongArray(value: unknown): boolean {
  if (value === undefined || value === null) {
    return true;
  }
  if (!isArray(value)) {
    return false;
  }
  let previous = -1n;
  for (const offset of value) {
    if (!isNonNegativeLong(offset) || BigInt(offset) <= previous) {
      return false;
    }
    previous = BigInt(offset);
  }
  return true;
}

function isNonNegativeLong(value: unknown): value is bigint | number {
  return isLongLike(value) && value >= 0;
}

function isByteArrayValue(value: unknown): value is Uint8Array {
  return value instanceof Uint8Array;
}

function isNonEmptyStringArray(value: unknown): value is string[] {
  return isStringArray(value) && value.length > 0;
}

function isStringArray(value: unknown): value is string[] {
  return isArray(value) && value.every((item) =>
    typeof item === 'string' && !!item
  );
}

function isArray(value: unknown): value is unknown[] {
  return Array.isArray(value);
}

function isMap(value: unknown): value is Map<unknown, unknown> {
  return typeof value === 'object' && value !== null && value instanceof Map;
}

function isPlainRecord(value: object): value is Record<string, unknown> {
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !isArray(value);
}
