import { hrtime } from 'node:process';
import type { FileIO } from '../../io/files/file-io.js';
import type { Schema, Snapshot, TableMetadata } from '../../metadata/index.js';
import type {
  ManifestPlanCounts,
  PlanOptions,
  ScanSourceTask,
} from '../planning/index.js';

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
      void Promise.resolve()
        .then(async () => {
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
        })
        .catch(() => {});
    },
  };
}
