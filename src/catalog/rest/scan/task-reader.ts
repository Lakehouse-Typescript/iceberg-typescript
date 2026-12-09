import { catalogError } from '../../errors.js';
import { parseRestPredicate } from '../../../expression-json/decode.js';
import {
  FileContent, referencedPositionDeletePath,
} from '../../../manifests/index.js';
import {
  array, asLong, integer, object, type Schema, type TableMetadata,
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

function referencedDeletes(
  task: Record<string, unknown>,
  deletes: readonly RestScanFile[],
  data: RestScanFile,
): RestScanFile[] {
  let hasVector = false;
  const selected = array(
    task['delete-file-references'] ?? [],
    'scan delete references',
  ).flatMap((index) => {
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
        return [];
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
      validatePositionDeletePartition(data, deletion);
      hasVector = true;
    }
    return [deletion];
  });
  if (hasVector) {
    return selected.filter(({ file }) =>
      file.format === 'PUFFIN' || file.content === FileContent.EqualityDeletes,
    );
  }
  for (const deletion of selected) {
    if (referencedPositionDeletePath(deletion.file) === data.file.path) {
      validatePositionDeletePartition(data, deletion);
    }
  }
  return selected;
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
        const selected = referencedDeletes(task, deletes, data);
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
