import type { ContentFileDescriptor } from '../../../manifests/index.js';
import type { Field, IcebergType, LongLike, Schema }
  from '../../../metadata/index.js';
import { elapsed } from '../metrics.js';
import type { RestCounterResult, RestScanReport } from '../metrics.js';
import type { RestScanOptions } from '../scan/index.js';
import { projectedFields } from '../../../scan/output/index.js';
import type { ManifestPlanCounts } from '../../../scan/planning/index.js';
import { wirePredicate } from '../scan/predicate.js';

function projectedLeaves(
  fields: readonly Field[],
): { id: number; name: string }[] {
  const leaves: { id: number; name: string }[] = [];
  const visit = (type: IcebergType, id: number, name: string): void => {
    if (typeof type === 'string') {
      leaves.push({ id, name });
    } else if (type.type === 'struct') {
      for (const child of type.fields) {
        visit(child.type, child.id, name + '.' + child.name);
      }
    } else if (type.type === 'list') {
      visit(type.element, type['element-id'], name + '.element');
    } else {
      visit(type.key, type['key-id'], name + '.key');
      visit(type.value, type['value-id'], name + '.value');
    }
  };
  for (const { type, id, name } of fields) {
    visit(type, id, name);
  }
  return leaves;
}

interface ReportTask {
  file: ContentFileDescriptor;
  deletes: readonly { file: ContentFileDescriptor }[];
}

export function scanMetricsReport(
  tableName: string,
  snapshotId: bigint,
  schema: Schema,
  options: Pick<
    RestScanOptions,
    'where' | 'columns' | 'predicateEncoding' | 'caseSensitive'
  >,
  tasks: readonly ReportTask[],
  duration: bigint,
  counts?: ManifestPlanCounts,
): RestScanReport {
  const projected = projectedLeaves(
    projectedFields(schema, options.columns, options.caseSensitive),
  );
  const filter = options.where
    ? (wirePredicate(
        schema,
        options.where,
        true,
        options.predicateEncoding,
        options.caseSensitive,
      ) ?? true)
    : true;
  let fileSize = 0n;
  let deleteSize = 0n;
  let deleteCount = 0n;
  for (const { file, deletes } of tasks) {
    fileSize += file.fileSize;
    for (const { file: deletion } of deletes) {
      deleteSize += deletion.contentSize ?? deletion.fileSize;
    }
    deleteCount += BigInt(deletes.length);
  }
  const count = (value: LongLike): RestCounterResult => ({
    unit: 'count',
    value,
  });
  return {
    'report-type': 'scan-report',
    'table-name': tableName,
    'snapshot-id': snapshotId,
    'schema-id': schema['schema-id'],
    filter,
    'projected-field-ids': projected.map((field) => field.id),
    'projected-field-names': projected.map((field) => field.name),
    metrics: {
      'total-planning-duration': elapsed(duration),
      'result-data-files': count(tasks.length),
      'result-delete-files': count(deleteCount),
      'total-file-size-in-bytes': { unit: 'bytes', value: fileSize },
      'total-delete-file-size-in-bytes': { unit: 'bytes', value: deleteSize },
      ...(counts && {
        'total-data-manifests': count(counts.dataManifests),
        'total-delete-manifests': count(counts.deleteManifests),
        'scanned-data-manifests': count(counts.scannedDataManifests),
        'scanned-delete-manifests': count(counts.scannedDeleteManifests),
        'skipped-data-manifests': count(
          counts.dataManifests - counts.scannedDataManifests,
        ),
        'skipped-delete-manifests': count(
          counts.deleteManifests - counts.scannedDeleteManifests,
        ),
        'skipped-data-files': count(counts.skippedDataFiles),
      }),
    },
  };
}

