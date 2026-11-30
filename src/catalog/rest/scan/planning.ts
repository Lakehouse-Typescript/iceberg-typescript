import { setTimeout as delay } from 'node:timers/promises';
import { IcebergError } from '../../../errors.js';
import { object, schemaFor, string, type Schema, type Snapshot }
  from '../../../metadata/index.js';
import { RestCatalogError } from '../errors.js';
import {
  restPathSegment, type HttpMethod, type RestTransport,
} from '../transport/transport.js';
import type { RestTableResponse } from '../types.js';
import { scanSchema } from '../../../scan/planning/manifest-pruning.js';
import { snapshotRef } from '../../../table/snapshot-refs.js';
import { readPlanResults, type PlanningRequest } from './plan-results.js';
import { scanRequest } from './request.js';
import { scanTaskReader } from './task-reader.js';
import type {
  RestAppendRange, RestScanOptions, RestScanPlan,
} from './types.js';
import {
  millisecondsPerMinute, millisecondsPerSecond,
} from '../../../units/time.js';

const defaultPollTimeoutMs = 5 * millisecondsPerMinute;
const pollRetryMaxExponent = 6;
const pollRetryMaxDelayMs = millisecondsPerMinute;

interface RemoteScanPlanning {
  transport: RestTransport;
  supports(method: HttpMethod, suffix: string): boolean;
  properties: Readonly<Record<string, string>>;
  tablePath: string;
  table: RestTableResponse;
  snapshot: Snapshot;
  options: RestScanOptions;
  range: RestAppendRange | undefined;
}

function pollingOptions(
  table: RestTableResponse,
  properties: RemoteScanPlanning['properties'],
  options: RestScanOptions,
): { signal: AbortSignal; retries: number } {
  const timeout =
    options.planningTimeoutMs ??
    Number(
      table.config['rest-scan-planning.poll-timeout-ms'] ??
        properties['rest-scan-planning.poll-timeout-ms'] ??
        defaultPollTimeoutMs,
    );
  const retries = Number(
    table.config['rest-scan-planning.poll-num-retries'] ??
      properties['rest-scan-planning.poll-num-retries'] ??
      10,
  );
  if (
    !Number.isSafeInteger(timeout) ||
    timeout < 1 ||
    timeout > 0x7fffffff ||
    !Number.isSafeInteger(retries) ||
    retries < 0
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid REST scan planning timeout or retry limit',
    );
  }
  const deadline = AbortSignal.timeout(timeout);
  const signal = options.signal
    ? AbortSignal.any([options.signal, deadline])
    : deadline;
  return { signal, retries };
}

async function pollScanPlan(
  result: Record<string, unknown>,
  activePlan: string | undefined,
  request: PlanningRequest,
  follow: (method: HttpMethod, suffix: string) => void,
  signal: AbortSignal,
  retries: number,
): Promise<Record<string, unknown>> {
  for (let polls = 0; result.status === 'submitted'; polls++) {
    if (!activePlan) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Missing ID for submitted scan plan',
      );
    }
    follow('GET', 'plan/{plan-id}');
    if (polls > retries) {
      throw new IcebergError(
        'TIMEOUT',
        'REST scan planning exceeded its poll retry limit',
      );
    }
    if (polls) {
      await delay(
        Math.min(
          millisecondsPerSecond *
            2 ** Math.min(polls - 1, pollRetryMaxExponent),
          pollRetryMaxDelayMs,
        ),
        undefined,
        { signal },
      );
    }
    result = await request('GET', activePlan);
  }
  return result;
}

function requireCompletedPlan(result: Record<string, unknown>): void {
  if (result.status === 'failed') {
    const error = object(result.error, 'scan planning error');
    throw new RestCatalogError(
      typeof error.code === 'number' ? error.code : 500,
      string(error.type, 'scan planning error type'),
      string(error.message, 'scan planning error message'),
    );
  }
  if (result.status === 'cancelled') {
    throw new IcebergError(
      'INVALID_OPERATION',
      'REST catalog cancelled scan planning',
    );
  }
  if (result.status !== 'completed') {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Invalid REST scan planning status',
    );
  }
}

function usesHistoricalSchema(
  table: RestTableResponse,
  options: RestScanOptions,
  range: RestAppendRange | undefined,
): boolean {
  return (
    !range &&
    (options.snapshotId !== undefined ||
      options.asOf !== undefined ||
      (options.ref !== undefined &&
        snapshotRef(table.metadata, options.ref)?.type === 'tag'))
  );
}

export async function planRemoteScan({
  transport,
  supports,
  properties,
  tablePath,
  table,
  snapshot,
  options,
  range,
}: RemoteScanPlanning): Promise<{ plan: RestScanPlan; schema: Schema }> {
  const follow = (method: HttpMethod, suffix: string): void => {
    if (!supports(method, suffix)) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `REST catalog does not advertise ${method} ${suffix}`,
      );
    }
  };
  follow('POST', 'plan');
  const { signal, retries } = pollingOptions(table, properties, options);
  const scope = { signal, authConfig: table.config, delegateStorage: true };
  const schema = range
    ? schemaFor(table.metadata)
    : scanSchema(table.metadata, snapshot, options);
  const historical = usesHistoricalSchema(table, options, range);
  const snapshotId = snapshot['snapshot-id'];
  const request: PlanningRequest = async (
    method: HttpMethod,
    path: string,
    body?: unknown,
    requestSignal = signal,
  ) =>
    object(
      (
        await transport.request(method, path, {}, body, {
          ...scope,
          signal: requestSignal,
        })
      ).body,
      'scan planning result',
    );
  let activePlan: string | undefined;
  try {
    const selection = range ?? { 'snapshot-id': snapshotId };
    let result = await request(
      'POST',
      tablePath + '/plan',
      scanRequest(schema, selection, options, historical),
    );
    const planId =
      result['plan-id'] == null
        ? undefined
        : string(result['plan-id'], 'scan plan ID');
    if (planId !== undefined) {
      activePlan = tablePath + '/plan/' + restPathSegment(planId);
    }
    if (result.status === 'submitted') {
      result = await pollScanPlan(
        result, activePlan, request, follow, signal, retries,
      );
    }
    if (result.status === 'cancelled' || result.status === 'failed') {
      activePlan = undefined;
    }
    requireCompletedPlan(result);
    const parse = scanTaskReader(table.metadata, schema, {
      appends: range !== undefined,
      relativePaths: snapshot['root-manifest'] !== undefined,
      caseSensitive: options.caseSensitive ?? true,
      functions: options.functions,
    });
    const { tasks, storageCredentials } = await readPlanResults({
      result,
      parse,
      requireTaskEndpoint: () => follow('POST', 'tasks'),
      fetchTask: (task, batchSignal) => request(
        'POST', tablePath + '/tasks', { 'plan-task': task }, batchSignal,
      ),
      signal,
    });
    const plan = {
      snapshotId,
      tasks,
      storageCredentials,
      ...(planId !== undefined && { planId }),
    };
    return { plan, schema };
  } catch (error) {
    if (activePlan && supports('DELETE', 'plan/{plan-id}')) {
      await transport
        .request('DELETE', activePlan, {}, undefined, {
          authConfig: scope.authConfig,
          signal: AbortSignal.timeout(millisecondsPerSecond),
        })
        .catch(() => {});
    }
    throw error;
  }
}
