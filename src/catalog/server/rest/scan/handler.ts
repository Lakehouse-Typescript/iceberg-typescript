import { catalogError } from '../../../errors.js';
import {
  array,
  parseMetadataObject,
  string,
  type DeepReadonly,
  type TableMetadata,
} from '../../../../metadata/index.js';
import { parseIcebergJson } from '../../../../metadata/json.js';
import type { TableIdentifier } from '../../../types.js';
import type {
  IcebergRestStorageAccess,
  RestActionState,
  RestTableAccessContext,
} from '../../types.js';
import {
  authorizeRestRequest,
  jsonResponse,
  noContent,
  readJson,
  record,
  string as readString,
} from '../transport/protocol.js';
import {
  assertNoRestrictedReadStorageAccess,
  loadTableReadRestrictions,
  loadVendedCredentials,
} from '../table/response.js';
import { authorizeStorageAccess } from '../storage/access.js';
import type { StoredScanPlan } from './plan.js';

function planState(value: string): StoredScanPlan {
  try {
    const parsed = record(parseIcebergJson(value), 'stored scan plan');
    const rawIdentifier = record(parsed.identifier, 'stored table identifier');
    const namespace = array(rawIdentifier.namespace, 'stored table namespace')
      .map((part) => string(part, 'stored namespace component'));
    const name = string(rawIdentifier.name, 'stored table name');
    const planId = string(parsed.planId, 'stored scan plan ID');
    const metadata = parseMetadataObject(parsed.metadata);
    const expiresAt = parsed.expiresAt;
    if (typeof expiresAt !== 'number' || !Number.isFinite(expiresAt)) {
      throw catalogError('INTERNAL_ERROR', 'Invalid scan plan expiry');
    }
    const result = record(parsed.result, 'stored scan plan response');
    const taskResults = record(parsed.taskResults, 'stored scan task results');
    return {
      planId,
      identifier: { namespace, name },
      metadata,
      expiresAt,
      result,
      taskResults: Object.fromEntries(Object.entries(taskResults).map(
        ([key, task]) => [key, record(task, 'stored scan task result')],
      )),
    };
  } catch (cause) {
    throw catalogError(
      'INTERNAL_ERROR',
      'Stored REST scan plan is invalid',
      { cause },
    );
  }
}

function sameIdentifier(
  left: TableIdentifier,
  right: TableIdentifier,
): boolean {
  return left.name === right.name &&
    left.namespace.length === right.namespace.length &&
    left.namespace.every((part, index) => part === right.namespace[index]);
}

function expired(plan: StoredScanPlan): boolean {
  return plan.expiresAt <= Date.now();
}

async function authorize(
  context: RestTableAccessContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  identifier: TableIdentifier,
): Promise<void> {
  await authorizeRestRequest(context, request, actionState, action, {
    namespace: identifier.namespace,
    identifier,
  });
}

function planNotFound(): never {
  throw catalogError('SCAN_PLAN_NOT_FOUND', 'No such scan plan');
}

export function requireStore(context: RestTableAccessContext) {
  const store = context.options.scanPlanStore;
  if (!store) {
    throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
  }
  return store;
}

async function storedPlan(
  context: RestTableAccessContext,
  planId: string,
  expected: TableIdentifier,
): Promise<StoredScanPlan> {
  const store = requireStore(context);
  const value = await store.get(planId);
  if (value === undefined) {
    return planNotFound();
  }
  const plan = planState(value);
  if (plan.planId !== planId) {
    throw catalogError('INTERNAL_ERROR', 'Stored scan plan ID is invalid');
  }
  if (!sameIdentifier(plan.identifier, expected)) {
    return planNotFound();
  }
  if (expired(plan)) {
    await store.delete(planId);
    return planNotFound();
  }
  return plan;
}

async function withCredentials(
  context: RestTableAccessContext,
  request: Request,
  actionState: RestActionState,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
  result: Record<string, unknown>,
  planId?: string,
  authorizedAccess?: IcebergRestStorageAccess,
): Promise<Response> {
  const readRestrictions = await loadTableReadRestrictions(
    context, request, identifier, metadata,
  );
  assertNoRestrictedReadStorageAccess(readRestrictions);
  const credentials = await loadVendedCredentials(
    context, request, actionState, identifier, metadata, planId,
    authorizedAccess, readRestrictions,
  );
  return jsonResponse({
    ...result,
    'storage-credentials': credentials,
  });
}

export async function readScanPlan(
  context: RestTableAccessContext,
  request: Request,
  identifier: TableIdentifier,
  planId: string,
  actionState: RestActionState,
): Promise<Response> {
  await authorize(context, request, actionState, 'table.scan.read', identifier);
  const access = await authorizeStorageAccess(
    context, request, actionState, identifier,
  );
  const plan = await storedPlan(context, planId, identifier);
  return withCredentials(
    context,
    request,
    actionState,
    identifier,
    plan.metadata,
    plan.result,
    planId,
    access,
  );
}

export async function cancelScanPlan(
  context: RestTableAccessContext,
  request: Request,
  identifier: TableIdentifier,
  planId: string,
  actionState: RestActionState,
): Promise<Response> {
  await authorize(
    context, request, actionState, 'table.scan.cancel', identifier,
  );
  await storedPlan(context, planId, identifier);
  await requireStore(context).delete(planId);
  return noContent();
}

export async function fetchScanTasks(
  context: RestTableAccessContext,
  request: Request,
  identifier: TableIdentifier,
  actionState: RestActionState,
): Promise<Response> {
  await authorize(
    context,
    request,
    actionState,
    'table.scan.fetch',
    identifier,
  );
  const access = await authorizeStorageAccess(
    context, request, actionState, identifier,
  );
  const input = await readJson(request, context.maxRequestBytes);
  const taskId = readString(input['plan-task'], 'plan task');
  const stored = await requireStore(context).getTask(taskId);
  if (!stored) {
    return planNotFound();
  }
  const plan = planState(stored.value);
  if (
    plan.planId !== stored.planId ||
    !sameIdentifier(plan.identifier, identifier)
  ) {
    return planNotFound();
  }
  if (expired(plan)) {
    await requireStore(context).delete(stored.planId);
    return planNotFound();
  }
  const result = plan.taskResults[taskId];
  if (!result) {
    return planNotFound();
  }
  return withCredentials(
    context,
    request,
    actionState,
    identifier,
    plan.metadata,
    result,
    stored.planId,
    access,
  );
}
