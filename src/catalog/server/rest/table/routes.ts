import type { Namespace, TableIdentifier } from '../../../types.js';
import type {
  RestActionState,
  RestServerContext,
  RestTableAccessContext,
} from '../../types.js';
import {
  cancelScanPlan,
  fetchScanTasks,
  readScanPlan,
} from '../scan/handler.js';
import { planTableScan } from '../scan/plan.js';
import { signTableRequest } from '../transport/sign.js';
import {
  handleMetricsReport,
  loadCredentials,
  unregisterTable,
} from './actions.js';

type Authorize = (
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  resource?: { namespace?: Namespace; identifier?: TableIdentifier },
) => Promise<void>;

export function routeTableSubresource(
  context: RestServerContext,
  request: Request,
  url: URL,
  method: string,
  id: TableIdentifier,
  parts: string[],
  actionState: RestActionState,
  authorize: Authorize,
): Promise<Response> | undefined {
  if (parts.length === 5 && parts[4] === 'unregister' && method === 'POST') {
    return unregisterTable(context, request, id, actionState, authorize);
  }
  if (
    parts.length === 5 && parts[4] === 'metrics' && method === 'POST' &&
    context.options.reportMetrics
  ) {
    return handleMetricsReport(context, request, id, actionState, authorize);
  }
  return routeTableAccess(
    context, request, url, method, id, parts, actionState,
  );
}

export function routeTableAccess(
  context: RestTableAccessContext,
  request: Request,
  url: URL,
  method: string,
  id: TableIdentifier,
  parts: string[],
  actionState: RestActionState,
): Promise<Response> | undefined {
  if (
    parts.length === 5 && parts[4] === 'credentials' && method === 'GET'
  ) {
    return loadCredentials(context, request, url, id, actionState);
  }
  if (parts.length === 5 && parts[4] === 'sign' && method === 'POST') {
    return signTableRequest(context, request, id, actionState);
  }
  if (parts.length === 5 && parts[4] === 'plan' && method === 'POST') {
    return planTableScan(context, request, id, actionState);
  }
  if (parts.length === 5 && parts[4] === 'tasks' && method === 'POST') {
    return fetchScanTasks(context, request, id, actionState);
  }
  if (parts.length === 6 && parts[4] === 'plan' && parts[5]) {
    if (method === 'GET') {
      return readScanPlan(context, request, id, parts[5], actionState);
    }
    if (method === 'DELETE') {
      return cancelScanPlan(context, request, id, parts[5], actionState);
    }
  }
  return undefined;
}
