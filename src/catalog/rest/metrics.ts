import { hrtime } from 'node:process';
import { IcebergError } from '../../errors.js';
import type { TableIdentifier } from '../types.js';
import { resolveMetadataPath } from '../../metadata/location.js';
import {
  array,
  asLong,
  integer,
  object,
  string,
} from '../../metadata/index.js';
import type {
  LongLike,
  Schema,
  Snapshot,
} from '../../metadata/index.js';
import type { ManifestPlanCounts, FileScanTask } from '../../scan/planning.js';
import type { RestScanOptions, RestScanPlan } from './scan/index.js';
import type { RestTableAccess, TableRoute } from './table-access.js';
import type { RestTransport } from './transport/transport.js';
import type {
  RestTableCommitOptions,
  RestTableResponse,
  TableCommit,
} from './types.js';

export interface RestCounterResult {
  unit: string;
  value: LongLike;
}
export interface RestTimerResult {
  'time-unit': string;
  count: LongLike;
  'total-duration': LongLike;
}
export type RestMetricResult = RestCounterResult | RestTimerResult;

interface RestReport {
  'table-name': string;
  'snapshot-id': LongLike;
  metrics: Readonly<Record<string, RestMetricResult>>;
  metadata?: Readonly<Record<string, string>>;
}

export interface RestScanReport extends RestReport {
  'report-type': 'scan-report';
  filter: boolean | Readonly<Record<string, unknown>>;
  'schema-id': number;
  'projected-field-ids': readonly number[];
  'projected-field-names': readonly string[];
}

export interface RestCommitReport extends RestReport {
  'report-type': 'commit-report';
  'sequence-number': LongLike;
  operation: string;
}

export type RestMetricsReport = RestScanReport | RestCommitReport;

export interface RestMetricsReportOptions extends RestTableCommitOptions {
  signal?: AbortSignal | undefined;
}

export function metricsRequest(report: RestMetricsReport): RestMetricsReport {
  const input = object(report, 'metrics report');
  const entries = Object.entries(object(input.metrics, 'report metrics'));
  const metrics = Object.fromEntries(
    entries.map<[string, RestMetricResult]>(([name, raw]) => {
      const metric = object(raw, `metric ${name}`);
      if (Object.hasOwn(metric, 'unit')) {
        return [
          name,
          {
            unit: string(metric.unit, 'metric unit'),
            value: asLong(metric.value, 'counter value'),
          },
        ];
      }
      return [
        name,
        {
          'time-unit': string(metric['time-unit'], 'timer unit'),
          count: asLong(metric.count, 'timer count'),
          'total-duration': asLong(metric['total-duration'], 'timer duration'),
        },
      ];
    }),
  );
  const metadata =
    input.metadata === undefined
      ? undefined
      : Object.fromEntries(
          Object.entries(object(input.metadata, 'report metadata')).map(
            ([name, value]) => [name, string(value, 'report metadata value')],
          ),
        );
  const base = {
    'table-name': string(input['table-name'], 'report table name'),
    'snapshot-id': asLong(input['snapshot-id'], 'report snapshot ID'),
    metrics,
    ...(metadata === undefined ? {} : { metadata }),
  };
  switch (input['report-type']) {
    case 'scan-report':
      return {
        ...base,
        'report-type': 'scan-report',
        filter:
          typeof input.filter === 'boolean'
            ? input.filter
            : object(input.filter, 'scan report filter'),
        'schema-id': integer(input['schema-id'], 'report schema ID'),
        'projected-field-ids': array(
          input['projected-field-ids'],
          'projected field IDs',
        ).map((id) => integer(id, 'projected field ID')),
        'projected-field-names': array(
          input['projected-field-names'],
          'projected field names',
        ).map((name) => string(name, 'projected field name')),
      };
    case 'commit-report':
      return {
        ...base,
        'report-type': 'commit-report',
        'sequence-number': asLong(
          input['sequence-number'],
          'report sequence number',
        ),
        operation: string(input.operation, 'report operation'),
      };
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Unsupported metrics report type',
      );
  }
}

export function elapsed(nanoseconds: bigint): RestTimerResult {
  return {
    'time-unit': 'nanoseconds',
    count: 1,
    'total-duration': nanoseconds,
  };
}

const snapshotCounters = new Map<string, string>([
  ...[
    'added-data-files',
    'total-data-files',
    'added-delete-files',
    'removed-delete-files',
    'total-delete-files',
    'added-equality-delete-files',
    'removed-equality-delete-files',
    'added-dvs',
    'removed-dvs',
    'added-records',
    'total-records',
    'added-equality-deletes',
    'removed-equality-deletes',
    'total-equality-deletes',
    'manifests-created',
    'manifests-replaced',
    'manifests-kept',
  ].map<[string, string]>((name) => [name, name]),
  ['deleted-data-files', 'removed-data-files'],
  ['deleted-records', 'removed-records'],
  ['added-files-size', 'added-files-size-bytes'],
  ['removed-files-size', 'removed-files-size-bytes'],
  ['total-files-size', 'total-files-size-bytes'],
  ['entries-processed', 'manifest-entries-processed'],
  ...['added', 'removed', 'total'].map<[string, string]>((prefix) => [
    prefix + '-position-deletes',
    prefix + '-positional-deletes',
  ]),
  ...['added', 'removed'].map<[string, string]>((prefix) => [
    prefix + '-position-delete-files',
    prefix + '-positional-delete-files',
  ]),
]);

export function commitMetricsReport(
  tableName: string,
  snapshot: Snapshot,
  duration: bigint,
): RestCommitReport | undefined {
  const summary = snapshot.summary;
  if (!summary?.operation) {
    return;
  }
  const metrics: Record<string, RestMetricResult> = {
    'total-duration': elapsed(duration),
  };
  for (const [source, name] of snapshotCounters) {
    const value = summary[source];
    if (value === undefined || !/^[+-]?\d+$/.test(value)) {
      continue;
    }
    try {
      metrics[name] = {
        unit: name.endsWith('-bytes') ? 'bytes' : 'count',
        value: asLong(BigInt(value), name),
      };
    } catch {
      // A summary can contain values outside the range of a report counter.
    }
  }
  return {
    'report-type': 'commit-report',
    'table-name': tableName,
    'snapshot-id': snapshot['snapshot-id'],
    'sequence-number': snapshot['sequence-number'] ?? 0n,
    operation: summary.operation,
    metrics,
  };
}

/**
 * Validates reports and tracks best-effort delivery of automatic scan and
 * commit metrics.
 */
export class RestMetricsReporter {
  private readonly pending = new Set<Promise<void>>();

  constructor(
    private readonly transport: RestTransport,
    private readonly tables: RestTableAccess,
    private readonly tableRoute: (id: TableIdentifier) => TableRoute,
    private readonly automatic: boolean,
  ) {}

  start(): bigint | undefined {
    if (this.automatic) {
      return hrtime.bigint();
    }
  }

  async flush(): Promise<void> {
    await Promise.all(this.pending);
  }

  async send(
    tablePath: string,
    report: RestMetricsReport,
    options: RestMetricsReportOptions,
  ): Promise<void> {
    await this.transport.request(
      'POST',
      tablePath + '/metrics',
      {},
      metricsRequest(report),
      options,
    );
  }

  private queueMetrics(deliver: () => Promise<void>): void {
    const delivery = Promise.resolve()
      .then(deliver)
      .catch(() => {})
      .finally(() => this.pending.delete(delivery));
    this.pending.add(delivery);
  }

  queueScan(
    route: TableRoute,
    table: RestTableResponse,
    snapshot: Snapshot,
    schema: Schema,
    options: RestScanOptions,
    tasks: RestScanPlan['tasks'] | FileScanTask[],
    started: bigint | undefined,
    counts?: ManifestPlanCounts,
  ): void {
    if (started === undefined) {
      return;
    }
    const duration = hrtime.bigint() - started;
    this.queueMetrics(async () => {
      const { scanMetricsReport } =
        await import('./catalog/scan-metrics.js');
      await this.send(
        route.path,
        scanMetricsReport(
          route.name,
          snapshot['snapshot-id'],
          schema,
          options,
          tasks,
          duration,
          counts,
        ),
        { authConfig: table.config },
      );
    });
  }

  queueCommit(
    change: TableCommit,
    duration: bigint,
    committed?: RestTableResponse,
    auth: RestTableCommitOptions = {},
  ): void {
    const added = change.updates.flatMap((update) =>
      update.action === 'add-snapshot' ? [update.snapshot] : [],
    );
    if (!added.length) {
      return;
    }
    const identifier = {
      namespace: [...change.identifier.namespace],
      name: change.identifier.name,
    };
    const uuid = change.requirements.find(
      (requirement) => requirement.type === 'assert-table-uuid',
    )?.uuid;
    this.queueMetrics(async () => {
      const route = this.tableRoute(identifier);
      const snapshots = new Map(
        added.map((snapshot) => [
          asLong(snapshot['snapshot-id'], 'reported snapshot ID'),
          snapshot,
        ]),
      );
      // A transaction response has no table metadata, so read the confirmed
      // snapshot sequences.
      const table =
        committed ?? (await this.tables.load(route.path, identifier, {}));
      if (uuid !== undefined && table.metadata['table-uuid'] !== uuid) {
        return;
      }
      const reports: Promise<void>[] = [];
      for (const snapshot of table.metadata.snapshots ?? []) {
        const id = snapshot['snapshot-id'];
        const receipt = snapshots.get(id);
        if (
          !receipt ||
          receipt['manifest-list'] !== snapshot['manifest-list']
        ) {
          continue;
        }
        const root = receipt['root-manifest'];
        if (
          (root === undefined
            ? undefined
            : resolveMetadataPath(table.metadata.location, root)) !==
          snapshot['root-manifest']
        ) {
          continue;
        }
        const report = commitMetricsReport(route.name, snapshot, duration);
        if (report) {
          reports.push(
            this.send(route.path, report, {
              ...auth,
              authConfig: auth.authConfig ?? table.config,
            }),
          );
        }
      }
      await Promise.allSettled(reports);
    });
  }
}
