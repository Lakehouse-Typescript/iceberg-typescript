import { hrtime } from 'node:process';
import type { FileIO } from '../../io/files/file-io.js';
import type { Schema, Snapshot, TableMetadata } from '../../metadata/index.js';
import type {
  ManifestPlanCounts,
  PlanOptions,
  ScanSourceTask,
} from '../planning/index.js';
import { IcebergError } from '../../errors.js';

export type ScanExecutionTermination =
  | 'completed'
  | 'cancelled'
  | 'failed'
  | 'consumer-stopped';

export interface ScanExecutionReport {
  /** Elapsed wall time from the first iterator read until it closes. */
  elapsedNs: bigint;
  /** Bytes returned by storage reads observed during this scan. */
  storageReadBytes: bigint;
  /** Data-file tasks passed to the task reader, including split ranges. */
  dataFileTasksStarted: number;
  /** How the scan iterator stopped. */
  termination: ScanExecutionTermination;
}

export type ScanExecutionMetricsReporter = (
  report: Readonly<ScanExecutionReport>,
) => void | Promise<void>;

type ScanMetricsReportResult = { error: unknown } | undefined;

const maxRetainedScanMetricsReportFailures = 32;
const pendingScanMetricsReports = new Set<Promise<ScanMetricsReportResult>>();
const failedScanMetricsReports: unknown[] = [];
let omittedScanMetricsReportFailures = 0;

function scheduleScanMetricsReport(
  report: () => void | Promise<void>,
): void {
  const pending = Promise.resolve()
    .then(report)
    .then(
      (): ScanMetricsReportResult => undefined,
      (error: unknown): ScanMetricsReportResult => ({ error }),
    );
  pendingScanMetricsReports.add(pending);
  void pending.then((result) => {
    pendingScanMetricsReports.delete(pending);
    if (result) {
      if (
        failedScanMetricsReports.length < maxRetainedScanMetricsReportFailures
      ) {
        failedScanMetricsReports.push(result.error);
      } else {
        omittedScanMetricsReportFailures++;
      }
    }
  });
}

/** Wait for queued scan metrics reports and surface any reporter failures. */
export async function flushScanMetrics(): Promise<void> {
  while (pendingScanMetricsReports.size > 0) {
    await Promise.all(pendingScanMetricsReports);
  }
  const failures = failedScanMetricsReports.splice(0);
  const omittedFailures = omittedScanMetricsReportFailures;
  omittedScanMetricsReportFailures = 0;
  const failureCount = failures.length + omittedFailures;
  if (omittedFailures > 0) {
    failures.push(new IcebergError(
      'INTERNAL_ERROR',
      `${omittedFailures} additional scan metrics reporter failures`,
    ));
  }
  if (failures.length > 0) {
    throw new AggregateError(
      failures,
      `${failureCount} scan metrics reporters failed`,
    );
  }
}

export function reportScanExecution(
  reporter: ScanExecutionMetricsReporter,
  report: ScanExecutionReport,
): void {
  scheduleScanMetricsReport(() => reporter(report));
}

export interface ScanPlanReport {
  tableLocation: string;
  snapshotId: bigint;
  schemaId: number;
  planningDurationNs: bigint;
  dataManifests: number;
  deleteManifests: number;
  scannedDataManifests: number;
  scannedDeleteManifests: number;
  skippedDataFiles: number;
  skippedDataFilesInManifests?: number;
  unknownPrunedDataFiles?: true;
  resultDataFiles: number;
  resultDeleteFiles: number;
  totalDataFileBytes: bigint;
  totalDeleteFileBytes: bigint;
  /** Advisory row estimate from matching snapshot statistics. */
  estimatedRows?: bigint;
}

export type ScanMetricsReporter = (
  report: Readonly<ScanPlanReport>,
) => void | Promise<void>;

export function trackScanPlan(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  schema: Schema,
  reporter: ScanMetricsReporter,
  options: PlanOptions,
  counts: ManifestPlanCounts = {
    dataManifests: 0,
    deleteManifests: 0,
    scannedDataManifests: 0,
    scannedDeleteManifests: 0,
    skippedDataFiles: 0,
  },
) {
  const started = hrtime.bigint();
  let resultDataFiles = 0;
  let resultDeleteFiles = 0;
  let totalDataFileBytes = 0n;
  let totalDeleteFileBytes = 0n;
  let candidateRows = 0n;
  const estimate =
    options.estimateRows && options.where
      ? {
          where: options.where,
          caseSensitive: options.caseSensitive,
          encryption: options.encryption,
          readLimits: options.readLimits,
        }
      : undefined;
  return {
    counts,
    add(task: ScanSourceTask) {
      resultDataFiles++;
      resultDeleteFiles += task.deletes.length;
      totalDataFileBytes += task.file.fileSize;
      for (const { file } of task.deletes) {
        totalDeleteFileBytes += file.contentSize ?? file.fileSize;
      }
      if (estimate) {
        candidateRows += task.file.recordCount;
      }
    },
    finish() {
      const report: ScanPlanReport = {
        tableLocation: table.location,
        snapshotId: snapshot['snapshot-id'],
        schemaId: schema['schema-id'],
        planningDurationNs: hrtime.bigint() - started,
        ...counts,
        resultDataFiles,
        resultDeleteFiles,
        totalDataFileBytes,
        totalDeleteFileBytes,
      };
      scheduleScanMetricsReport(async () => {
        const rows =
          estimate &&
          (await import('../planning/estimates.js')
            .then(({ estimateScanRows }) =>
              estimateScanRows(
                io, table, snapshot, schema, candidateRows, estimate,
              ),
            )
            .catch(() => undefined));
        if (rows !== undefined) {
          report.estimatedRows = rows;
        }
        await reporter(report);
      });
    },
  };
}
