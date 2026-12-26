import { catalogError } from '../../errors.js';
import {
  deleteAppliesThrough, deletePartitionMismatch, globalEqualityDelete,
} from '../../../deletes/applicability.js';
import { parseRestPredicate } from '../../../expression-json/decode.js';
import {
  FileContent, referencedPositionDeletePath,
} from '../../../manifests/index.js';
import {
  array, asLong, integer, isUnpartitioned, object, specsFor,
  type Schema, type TableMetadata,
} from '../../../metadata/index.js';
import { bindScanPredicate } from '../../../predicate/index.js';
import {
  positionDeletePartitionMatches,
  validatePositionDeletePartition,
} from '../../../scan/planning/delete-index.js';
import type { ScanFunctionResolver } from '../../../scan/planning/index.js';
import { scanContentReader } from './content-file.js';
import type { RestFileScanTask, RestScanFile } from './types.js';
import { positiveLong } from './wire-values.js';

function setTaskSequence(
  task: Record<string, unknown>,
  data: RestScanFile,
): void {
  if (task['data-sequence-number'] == null) {
    return;
  }
  const sequence = positiveLong(
    task['data-sequence-number'],
    'scan task data sequence number',
  );
  const { file, dataSequenceNumber } = data;
  if (dataSequenceNumber !== undefined && dataSequenceNumber !== sequence) {
    throw catalogError(
      'INVALID_RESPONSE',
      `Conflicting data sequence numbers for scan file ${file.path}`,
    );
  }
  data.dataSequenceNumber = sequence;
}

function appliesToTask(
  data: RestScanFile,
  deletion: RestScanFile,
  unpartitioned: ReadonlySet<number>,
): boolean {
  const { file, specId, dataSequenceNumber: sequence } = deletion;
  // Sequence numbers are optional in server plans. Never infer them from
  // the snapshot or the file sequence number.
  if (
    data.dataSequenceNumber !== undefined &&
    sequence !== undefined &&
    data.dataSequenceNumber > deleteAppliesThrough(file.content, sequence)
  ) {
    return false;
  }
  if (globalEqualityDelete(file.content, unpartitioned.has(specId))) {
    return true;
  }
  const path = referencedPositionDeletePath(file);
  if (path !== undefined) {
    if (path !== data.file.path) {
      return false;
    }
    validatePositionDeletePartition(data, deletion);
    return true;
  }
  return deletePartitionMismatch(data, deletion) === undefined;
}

function referencedDeletes(
  task: Record<string, unknown>,
  deletes: readonly RestScanFile[],
  data: RestScanFile,
  unpartitioned: ReadonlySet<number>,
  appends: boolean,
): RestScanFile[] {
  let hasVector = false;
  const selected: RestScanFile[] = [];
  const references = array(
    task['delete-file-references'] ?? [],
    'scan delete references',
  );
  for (const index of references) {
    const deletion = deletes[integer(index, 'scan delete reference')];
    if (!deletion) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Invalid scan delete reference',
      );
    }
    if (deletion.file.format === 'PUFFIN') {
      if (deletion.file.referencedDataFile !== data.file.path) {
        throw catalogError(
          'INVALID_RESPONSE',
          'Scan deletion vector references a different data file',
        );
      }
      if (!positionDeletePartitionMatches(data, deletion)) {
        continue;
      }
      if (hasVector) {
        throw catalogError(
          'INVALID_RESPONSE',
          `Multiple deletion vectors for ${data.file.path}`,
        );
      }
      if (
        data.dataSequenceNumber !== undefined &&
        deletion.dataSequenceNumber !== undefined &&
        deletion.dataSequenceNumber < data.dataSequenceNumber
      ) {
        throw catalogError(
          'INVALID_RESPONSE',
          `Deletion vector predates data file ${data.file.path}`,
        );
      }
      hasVector = true;
    }
    selected.push(deletion);
  }
  if (!selected.length) {
    return selected;
  }
  return selected.filter((deletion) => {
    if (deletion.file.format === 'PUFFIN') {
      return true;
    }
    if (hasVector && deletion.file.content === FileContent.PositionDeletes) {
      return false;
    }
    // Incremental append scans reject ordinary delete references outright.
    return appends || appliesToTask(data, deletion, unpartitioned);
  });
}

export function scanTaskReader(
  table: TableMetadata,
  schema: Schema,
  {
    appends = false,
    relativePaths = false,
    caseSensitive = true,
    functions,
  }: {
    appends?: boolean;
    relativePaths?: boolean;
    caseSensitive?: boolean;
    functions?: ScanFunctionResolver | undefined;
  } = {},
): (result: Record<string, unknown>) => RestFileScanTask[] {
  const contentFile = scanContentReader(table, relativePaths);
  const unpartitioned = new Set(
    specsFor(table).filter(isUnpartitioned).map((spec) => spec['spec-id']),
  );
  const locations = new Set<string>();
  return (result) => {
    const deletes = array(
      result['delete-files'] ?? [],
      'scan delete files',
    ).map((file) => contentFile(file, false));
    return array(result['file-scan-tasks'] ?? [], 'scan file tasks').map(
      (value) => {
        const task = object(value, 'scan file task');
        const data = contentFile(task['data-file'], true);
        setTaskSequence(task, data);
        if (
          (task.start !== undefined &&
            asLong(task.start, 'scan start') !== 0n) ||
          (task.length !== undefined &&
            asLong(task.length, 'scan length') !== data.file.fileSize)
        ) {
          throw catalogError(
            'UNSUPPORTED_FEATURE',
            'Server returned an unsupported partial file scan task',
          );
        }
        if (!appends) {
          if (locations.has(data.file.path)) {
            throw catalogError(
              'INVALID_RESPONSE',
              'Server returned a duplicate file scan task',
            );
          }
          locations.add(data.file.path);
        }
        const residual = Object.hasOwn(task, 'residual-filter')
          ? parseRestPredicate(
              schema,
              task['residual-filter'],
              false,
              false,
              caseSensitive,
              functions !== undefined,
            )
          : undefined;
        if (residual) {
          bindScanPredicate(schema, residual, true, caseSensitive, functions);
        }
        const selected = referencedDeletes(
          task, deletes, data, unpartitioned, appends,
        );
        if (appends && selected.some(({ file }) =>
          !relativePaths || file.format !== 'PUFFIN'
        )) {
          throw catalogError(
            'INVALID_RESPONSE',
            'Server returned delete files for an incremental append scan',
          );
        }
        return { ...data, deletes: selected, ...(residual && { residual }) };
      },
    );
  };
}
