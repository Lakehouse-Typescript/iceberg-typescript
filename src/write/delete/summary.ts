import type { ContentFileDescriptor } from '../../manifests/index.js';
import { FileContent } from '../../manifests/index.js';

export function positionDeleteSummary(
  added: ContentFileDescriptor[],
  removed: ContentFileDescriptor[],
): Record<string, string> {
  const vectors = (files: ContentFileDescriptor[]): number =>
    files.filter((file) => file.format === 'PUFFIN').length;
  const count = (files: ContentFileDescriptor[]): string =>
    String(files.reduce((sum, file) => sum + file.recordCount, 0n));
  const size = (files: ContentFileDescriptor[]): string =>
    String(
      files.reduce(
        (sum, file) => sum + (file.contentSize ?? file.fileSize),
        0n,
      ),
    );
  const removedPositions = removed.filter(
    (file) => file.content === FileContent.PositionDeletes,
  );
  const addedVectors = vectors(added);
  const removedVectors = vectors(removedPositions);
  return {
    'added-delete-files': String(added.length),
    'removed-delete-files': String(removed.length),
    'added-position-delete-files': String(added.length - addedVectors),
    'removed-position-delete-files': String(
      removedPositions.length - removedVectors,
    ),
    'added-dvs': String(addedVectors),
    'removed-dvs': String(removedVectors),
    'added-position-deletes': count(added),
    'removed-position-deletes': count(removedPositions),
    'added-files-size': size(added),
    'removed-files-size': size(removed),
  };
}
