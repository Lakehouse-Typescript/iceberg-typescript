import { IcebergError } from '../errors.js';
import type { ContentFileDescriptor } from '../manifests/index.js';
import { FileContent, fileIdentity } from '../manifests/index.js';
import type { FileScanTask } from '../scan/planning/index.js';
import type { AppendOptions } from './types.js';

export function stagedWriteSummary(
  options: AppendOptions,
): Record<string, string> {
  if (options.wapId === undefined) {
    return {};
  }
  if (
    !options.stageOnly ||
    typeof options.wapId !== 'string' ||
    !options.wapId
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'A WAP ID must be a nonempty string on a staged write',
    );
  }
  return { 'wap.id': options.wapId };
}

export function appendSummary(
  files: ContentFileDescriptor[],
): Record<string, string> {
  return {
    operation: 'append',
    'added-data-files': String(files.length),
    'added-records': String(
      files.reduce((sum, file) => sum + file.recordCount, 0n),
    ),
    'added-files-size': String(
      files.reduce((sum, file) => sum + file.fileSize, 0n),
    ),
  };
}

export function replacementSummary(
  files: ContentFileDescriptor[],
  removed: ContentFileDescriptor[],
): Record<string, string> {
  return {
    ...fileChangeSummary(files, removed, 'overwrite'),
    'replace-partitions': 'true',
  };
}

export function fileChangeSummary(
  files: ContentFileDescriptor[],
  removed: ContentFileDescriptor[],
  operation: 'delete' | 'overwrite' | 'replace',
): Record<string, string> {
  const data = removed.filter((file) => file.content === FileContent.Data);
  return {
    ...appendSummary(files),
    operation,
    'deleted-data-files': String(data.length),
    'removed-delete-files': String(removed.length - data.length),
    'deleted-records': String(
      data.reduce((sum, file) => sum + file.recordCount, 0n),
    ),
    'removed-files-size': String(
      removed.reduce(
        (sum, file) => sum + (file.contentSize ?? file.fileSize),
        0n,
      ),
    ),
  };
}

export function unusedDeletesAfterRemovingFiles(
  tasks: Iterable<FileScanTask, unknown, unknown>,
  paths: ReadonlySet<string>,
): ContentFileDescriptor[] {
  const retained = new Set<string>();
  const candidates = new Map<string, ContentFileDescriptor>();
  for (const task of tasks) {
    const removing = paths.has(task.file.path);
    for (const { file } of task.deletes) {
      const identity = fileIdentity(file);
      if (removing) {
        candidates.set(identity, file);
      } else {
        retained.add(identity);
      }
    }
  }
  return Array.from(candidates)
    .filter(([identity]) => !retained.has(identity))
    .map(([, file]) => file);
}
