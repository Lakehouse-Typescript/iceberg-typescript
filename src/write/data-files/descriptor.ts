import type {
  ContentFileDescriptor, Partition,
} from '../../manifests/model.js';
import type { LongLike } from '../../metadata/types.js';

export interface FileDescriptor extends Pick<
  ContentFileDescriptor,
  | 'path'
  | 'sortOrderId'
  | 'keyMetadata'
  | 'splitOffsets'
  | 'columnSizes'
  | 'valueCounts'
  | 'nullCounts'
  | 'nanCounts'
  | 'totalBytes'
  | 'tightStats'
  | 'lowerBounds'
  | 'upperBounds'
> {
  partition?: Partition;
  recordCount: LongLike;
  fileSize: LongLike;
  specId?: number;
}
