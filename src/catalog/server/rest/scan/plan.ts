import {
  catalogError,
  getIcebergErrorCode,
} from '../../../errors.js';
import { parseRestPredicate } from '../../../../expression-json/decode.js';
import { validateDeletionVectorMetadata } from '../../../../manifests/model.js';
import {
  asLong,
  array,
  isRecord,
  schemaFor,
  selectSnapshot,
  string,
  validateSchema,
  type DeepReadonly,
  type Schema,
  type TableMetadata,
} from '../../../../metadata/index.js';
import { projectionPath } from '../../../../metadata/schema/fields.js';
import { stringifyIcebergJson } from '../../../../metadata/json.js';
import { selectedStats } from '../../../../scan/output/plan.js';
import { assertScanPredicateDepth } from '../../../../scan/predicate-depth.js';
import type { FileScanTask } from '../../../../scan/planning/index.js';
import { scanSchema } from '../../../../scan/planning/scan-schema.js';
import { and, bindScanPredicate } from '../../../../predicate/index.js';
import type { Predicate } from '../../../../predicate/index.js';
import type { TableIdentifier } from '../../../types.js';
import type {
  IcebergRestTableAccessTable,
  RestActionState,
  RestTableAccessContext,
} from '../../types.js';
import {
  authorizeRestRequest,
  jsonResponse,
  readJson,
} from '../transport/protocol.js';
import {
  loadTableReadRestrictions,
  loadVendedCredentials,
} from '../table/response.js';
import { authorizeStorageAccess } from '../storage/access.js';
import { projectTaskStats, wireTasks } from './serialization.js';
import { requireStore } from './handler.js';
import { bindReadRestrictions } from '../../../rest/restrictions.js';

export interface StoredScanPlan {
  planId: string;
  identifier: TableIdentifier;
  metadata: DeepReadonly<TableMetadata>;
  expiresAt: number;
  result: Record<string, unknown>;
  taskResults: Record<string, Record<string, unknown>>;
}

function parseScanPredicate(
  schema: Schema,
  value: unknown,
  caseSensitive: boolean,
  requireFieldIds = false,
): ReturnType<typeof parseRestPredicate> {
  assertScanPredicateDepth(value);
  try {
    return parseRestPredicate(
      schema, value, requireFieldIds, false, caseSensitive,
    );
  } catch (error) {
    if (getIcebergErrorCode(error) === 'INVALID_RESPONSE') {
      throw catalogError('INVALID_ARGUMENT', 'Invalid scan filter', {
        cause: error,
      });
    }
    throw error;
  }
}

function requestBoolean(
  body: Record<string, unknown>,
  key: string,
  fallback: boolean,
): boolean {
  const value = body[key];
  if (value === undefined) {
    return fallback;
  }
  if (typeof value !== 'boolean') {
    throw catalogError('INVALID_ARGUMENT', `Expected ${key} boolean`);
  }
  return value;
}

function requestArray(
  body: Record<string, unknown>,
  key: string,
): string[] | undefined {
  if (body[key] === undefined) {
    return;
  }
  return array(body[key], `scan ${key}`).map((value) =>
    string(value, `scan ${key} value`),
  );
}

function requestLong(
  body: Record<string, unknown>,
  key: string,
): bigint | undefined {
  const value = body[key];
  if (value === undefined) {
    return;
  }
  return asLong(value, key);
}

function requestScanSchema(
  metadata: DeepReadonly<TableMetadata>,
  snapshotId: bigint | undefined,
  useSnapshotSchema: boolean,
): DeepReadonly<Schema> {
  const selected = selectSnapshot(
    metadata,
    snapshotId === undefined ? {} : { snapshotId },
  );
  if (!selected) {
    return schemaFor(metadata);
  }
  return scanSchema(
    metadata,
    selected,
    snapshotId === undefined
      ? { useSnapshotSchema }
      : { snapshotId, useSnapshotSchema },
  );
}

function readScanRequest(
  body: Record<string, unknown>,
  metadata: DeepReadonly<TableMetadata>,
  startInclusive: boolean,
  readRestrictions: unknown,
) {
  const snapshotId = requestLong(body, 'snapshot-id');
  const startSnapshotId = requestLong(body, 'start-snapshot-id');
  const endSnapshotId = requestLong(body, 'end-snapshot-id');
  const hasIncremental =
    startSnapshotId !== undefined || endSnapshotId !== undefined;
  if (hasIncremental !== (startSnapshotId !== undefined &&
    endSnapshotId !== undefined)) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Incremental planning requires both snapshot boundaries',
    );
  }
  if (hasIncremental && snapshotId !== undefined) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Choose point-in-time or incremental scan planning',
    );
  }
  const caseSensitive = requestBoolean(body, 'case-sensitive', true);
  const useSnapshotSchema = requestBoolean(
    body,
    'use-snapshot-schema',
    false,
  );
  const schema = hasIncremental
    ? schemaFor(metadata)
    : requestScanSchema(metadata, snapshotId, useSnapshotSchema);
  validateSchema(schema);
  bindReadRestrictions(schema, readRestrictions);
  const select = requestArray(body, 'select');
  for (const field of select ?? []) {
    if (!projectionPath(schema.fields, field, caseSensitive)) {
      throw catalogError(
        'INVALID_ARGUMENT', `Unknown scan projection ${field}`,
      );
    }
  }
  const statsFields = requestArray(body, 'stats-fields');
  if (statsFields) {
    selectedStats(schema, statsFields, caseSensitive);
  }
  const minRowsRequested = requestLong(body, 'min-rows-requested');
  if (minRowsRequested !== undefined && minRowsRequested < 0n) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid minimum requested row count',
    );
  }
  const requestWhere = body.filter === undefined
    ? undefined
    : parseScanPredicate(schema, body.filter, caseSensitive);
  const restrictions = isRecord(readRestrictions)
    ? readRestrictions
    : undefined;
  const rawPolicyFilter = restrictions?.['required-row-filter'];
  const policyWhere = rawPolicyFilter === undefined ||
      rawPolicyFilter === null || rawPolicyFilter === true
    ? undefined
    : parseScanPredicate(schema, rawPolicyFilter, true, true);
  const where: Predicate | undefined = requestWhere && policyWhere
    ? and(requestWhere, policyWhere)
    : requestWhere ?? policyWhere;
  if (where) {
    bindScanPredicate(schema, where, false, caseSensitive);
  }
  return {
    schema,
    caseSensitive,
    useSnapshotSchema,
    snapshotId,
    startSnapshotId,
    endSnapshotId,
    hasIncremental,
    startInclusive,
    minRowsRequested,
    where,
    statsFields,
  };
}

type ScanRequest = ReturnType<typeof readScanRequest>;

function initialPlanTaskCount(
  tasks: readonly FileScanTask[],
  minRowsRequested: bigint | undefined,
  maxTasks: number,
): number {
  const limit = Math.min(tasks.length, maxTasks);
  if (minRowsRequested === undefined) {
    return limit;
  }
  let rows = 0n;
  let count = 0;
  while (count < limit && rows < minRowsRequested) {
    const task = tasks[count];
    if (!task) {
      break;
    }
    rows += task.file.recordCount;
    count++;
  }
  return count;
}

async function planScanFiles(
  table: IcebergRestTableAccessTable,
  selection: ScanRequest,
): Promise<FileScanTask[]> {
  const { statsFields } = selection;
  if (selection.hasIncremental) {
    const startSnapshotId = selection.startSnapshotId;
    const endSnapshotId = selection.endSnapshotId;
    if (startSnapshotId === undefined || endSnapshotId === undefined) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Incremental planning requires both snapshot boundaries',
      );
    }
    const options = {
      ...(selection.startInclusive
        ? { fromSnapshotInclusive: startSnapshotId }
        : { fromSnapshotExclusive: startSnapshotId }),
      toSnapshot: endSnapshotId,
      ...(selection.where && { where: selection.where }),
      caseSensitive: selection.caseSensitive,
    };
    if (!table.planAppendFiles) {
      throw catalogError(
        'UNSUPPORTED_FEATURE', 'Table cannot plan incremental scans',
      );
    }
    let tasks = await table.planAppendFiles(options);
    const residual = selection.where;
    if (residual) {
      tasks = tasks.map((task) => ({ ...task, residual }));
    }
    if (statsFields) {
      const ids = selectedStats(
        selection.schema,
        statsFields,
        selection.caseSensitive,
      );
      tasks = tasks.map((task) => projectTaskStats(task, ids));
    }
    return tasks;
  }
  if (!table.planFiles) {
    throw catalogError('UNSUPPORTED_FEATURE', 'Table cannot plan scans');
  }
  return table.planFiles({
    ...(selection.snapshotId !== undefined && {
      snapshotId: selection.snapshotId,
    }),
    useSnapshotSchema: selection.useSnapshotSchema,
    caseSensitive: selection.caseSensitive,
    ...(selection.where && { where: selection.where }),
    ...(statsFields && { statsFields }),
  });
}

function scanSnapshot(
  metadata: DeepReadonly<TableMetadata>,
  selection: ScanRequest,
) {
  const snapshotId = selection.hasIncremental
    ? selection.endSnapshotId
    : selection.snapshotId;
  if (snapshotId === undefined) {
    return selectSnapshot(metadata);
  }
  return selectSnapshot(metadata, { snapshotId });
}

async function resolveVectorSizes(
  table: IcebergRestTableAccessTable,
  tasks: FileScanTask[],
  requestSignal: AbortSignal,
): Promise<FileScanTask[]> {
  // A native v4 manifest records only the blob range. REST requires the
  // total size, even when vectors from one Puffin span multiple plan pages.
  const paths = new Set<string>();
  for (const task of tasks) {
    for (const { file } of task.deletes) {
      if (file.colocated && file.fileSize === 0n) {
        paths.add(file.path);
      }
    }
  }
  if (!paths.size) {
    return tasks;
  }
  const sizes = new Map<string, bigint>();
  const pending = paths.values();
  const cancel = new AbortController();
  const signal = AbortSignal.any([requestSignal, cancel.signal]);
  async function worker(): Promise<void> {
    try {
      for (const path of pending) {
        signal.throwIfAborted();
        const size = await table.puffinFileSize?.(path, signal);
        if (size === undefined) {
          throw catalogError(
            'UNSUPPORTED_FEATURE',
            'Server planning requires the size of each v4 Puffin file',
          );
        }
        sizes.set(path, size);
      }
    } catch (error) {
      cancel.abort(error);
    }
  }
  await Promise.all(Array.from({ length: Math.min(paths.size, 8) }, worker));
  signal.throwIfAborted();
  return tasks.map((task) => {
    if (!task.deletes.length) {
      return task;
    }
    const deletes = task.deletes.map((deletion) => {
      const { file } = deletion;
      const fileSize = sizes.get(file.path);
      if (fileSize === undefined || !file.colocated || file.fileSize !== 0n) {
        return deletion;
      }
      const resolved = { ...file, fileSize };
      validateDeletionVectorMetadata(resolved, 4);
      return { ...deletion, file: resolved };
    });
    return { ...task, deletes };
  });
}

export async function planTableScan(
  context: RestTableAccessContext,
  request: Request,
  identifier: TableIdentifier,
  actionState: RestActionState,
): Promise<Response> {
  await authorizeRestRequest(context, request, actionState, 'table.scan', {
    namespace: identifier.namespace,
    identifier,
  });
  const access = await authorizeStorageAccess(
    context, request, actionState, identifier,
  );
  const body = await readJson(request, context.maxRequestBytes);
  const table = await context.catalog.loadTable(identifier, {
    signal: request.signal,
  });
  const metadata = table.metadata;
  const readRestrictions = await loadTableReadRestrictions(
    context, request, identifier, metadata,
  );
  const inclusive =
    context.defaults['rest-scan-planning.start-snapshot-inclusive'] === 'true';
  const selection = readScanRequest(
    body, metadata, inclusive, readRestrictions,
  );
  const planned = await planScanFiles(table, selection);
  request.signal.throwIfAborted();
  const snapshot = scanSnapshot(metadata, selection);
  const relativePaths = snapshot?.['root-manifest'] !== undefined;
  const tasks = relativePaths
    ? await resolveVectorSizes(table, planned, request.signal) : planned;
  const initialTaskCount = initialPlanTaskCount(
    tasks,
    selection.minRowsRequested,
    context.scanPlanBatchSize,
  );
  const planId = context.options.scanPlanStore &&
      tasks.length > initialTaskCount
    ? crypto.randomUUID()
    : undefined;
  const pageTasks = planId
    ? tasks.slice(0, initialTaskCount)
    : tasks;
  const result: Record<string, unknown> = {
    status: 'completed',
    ...wireTasks(
      metadata,
      selection.schema,
      pageTasks,
      selection.caseSensitive,
      relativePaths,
    ),
    ...(planId !== undefined && { 'plan-id': planId }),
  };
  const credentials = await loadVendedCredentials(
    context, request, actionState, identifier, metadata, planId, access,
    readRestrictions,
  );
  request.signal.throwIfAborted();
  if (planId) {
    const taskResults: Record<string, Record<string, unknown>> = {};
    const taskIds: string[] = [];
    for (
      let offset = initialTaskCount;
      offset < tasks.length;
      offset += context.scanPlanBatchSize
    ) {
      const taskId = crypto.randomUUID();
      taskIds.push(taskId);
      taskResults[taskId] = wireTasks(
        metadata,
        selection.schema,
        tasks.slice(offset, offset + context.scanPlanBatchSize),
        selection.caseSensitive,
        relativePaths,
      );
    }
    result['plan-tasks'] = taskIds;
    const expiresAt = Date.now() + context.scanPlanLifetimeMs;
    const stored = {
      planId,
      identifier,
      metadata,
      expiresAt,
      result,
      taskResults,
    };
    await requireStore(context).put(
      planId,
      stringifyIcebergJson(stored),
      taskIds,
      expiresAt,
    );
  }
  return jsonResponse({ ...result, 'storage-credentials': credentials });
}
