import {
  deleteAppliesThrough, deletePartitionMismatch, globalEqualityDelete,
} from '../../deletes/applicability.js';
import { partitionKey } from '../../values/index.js';
import { IcebergError } from '../../errors.js';
import type { EqualityDeleteMetrics } from '../equality-metrics.js';
import type { Schema } from '../../metadata/index.js';
import type {
  ContentFile, ContentFileDescriptor, EqualityDeleteFile,
} from '../../manifests/index.js';
import { FileContent, referencedPositionDeletePath }
  from '../../manifests/model.js';
import { lowerBound } from '../../values/binary-search.js';
import type { PlannedFile } from './plan-types.js';

interface IndexedDelete {
  deletion: PlannedFile<ContentFile>;
  order: number;
  applicableThrough: bigint;
}

interface DeleteSequenceRange {
  min: bigint;
  max: bigint;
  sorted?: IndexedDelete[];
}

type FileWithSpec = Pick<PlannedFile, 'file' | 'specId'>;

export function validatePositionDeletePartition(
  data: FileWithSpec,
  deletion: FileWithSpec,
  dataPartition = partitionKey(data.file.partition),
): void {
  const mismatch = deletePartitionMismatch(data, deletion, dataPartition);
  if (mismatch === 'spec') {
    throw new IcebergError(
      'INVALID_METADATA',
      `Mismatched partition specs (${deletion.specId}, ${data.specId
        }) for position delete ${deletion.file.path} and data file ${data.file
        .path}`,
    );
  }
  if (mismatch === 'tuple') {
    throw new IcebergError(
      'INVALID_METADATA',
      `Mismatched partition tuples for position delete ${deletion.file
        .path} and data file ${data.file.path}`,
    );
  }
}

export class ScanDeleteIndex {
  private readonly global: IndexedDelete[] = [];
  private readonly byPath = new Map<string, IndexedDelete[]>();
  private readonly vectorSequences = new Map<string, bigint>();
  private readonly bySpec = new Map<number, Map<string, IndexedDelete[]>>();
  private readonly ranges = new WeakMap<IndexedDelete[], DeleteSequenceRange>();
  private hasEquality = false;
  private equalityMetricsType: typeof EqualityDeleteMetrics | undefined;
  private equalityMetrics: EqualityDeleteMetrics | undefined;
  private nextOrder = 0;

  constructor(
    private readonly unpartitioned: ReadonlySet<number>,
    private readonly schema: Schema,
    private readonly sourceTypeChanges: () => ReadonlySet<number>,
  ) {}

  private matchesEquality(
    data: ContentFileDescriptor,
    deletion: EqualityDeleteFile,
  ): boolean {
    if (!this.equalityMetrics) {
      const metricsType = this.equalityMetricsType;
      if (!metricsType) {
        throw new IcebergError('INTERNAL_ERROR', 'Missing equality metrics');
      }
      this.equalityMetrics = new metricsType(
        this.schema,
        this.sourceTypeChanges(),
      );
    }
    return this.equalityMetrics.mightMatch(data, deletion);
  }

  prepareEquality(): Promise<void> | undefined {
    if (this.hasEquality && !this.equalityMetricsType) {
      return import('../equality-metrics.js').then(
        ({ EqualityDeleteMetrics }) => {
          this.equalityMetricsType = EqualityDeleteMetrics;
        },
      );
    }
  }

  add(deletion: PlannedFile<ContentFile>): void {
    const { file, specId } = deletion;
    this.hasEquality ||= file.content === FileContent.EqualityDeletes;
    const indexed = {
      deletion,
      order: this.nextOrder++,
      applicableThrough: deleteAppliesThrough(
        file.content, deletion.dataSequenceNumber,
      ),
    };
    if (globalEqualityDelete(file.content, this.unpartitioned.has(specId))) {
      this.global.push(indexed);
      return;
    }
    const reference = referencedPositionDeletePath(file, false);
    if (reference != null) {
      if (file.format === 'PUFFIN') {
        const sequence = this.vectorSequences.get(reference);
        if (sequence === undefined || deletion.dataSequenceNumber < sequence) {
          this.vectorSequences.set(reference, deletion.dataSequenceNumber);
        }
      }
      const specific = this.byPath.get(reference) ?? [];
      specific.push(indexed);
      this.byPath.set(reference, specific);
      return;
    }
    let partitions = this.bySpec.get(specId);
    if (!partitions) {
      partitions = new Map();
      this.bySpec.set(specId, partitions);
    }
    const key = partitionKey(file.partition);
    const shared = partitions.get(key) ?? [];
    shared.push(indexed);
    partitions.set(key, shared);
  }

  private candidates(
    entries: IndexedDelete[] | undefined,
    sequence: bigint,
  ): readonly IndexedDelete[] | undefined {
    const first = entries?.[0];
    if (!first || !entries || entries.length < 16) {
      return entries;
    }
    let range = this.ranges.get(entries);
    if (!range) {
      let min = first.applicableThrough;
      let max = min;
      for (const { applicableThrough } of entries) {
        if (applicableThrough < min) {
          min = applicableThrough;
        }
        if (applicableThrough > max) {
          max = applicableThrough;
        }
      }
      range = { min, max };
      this.ranges.set(entries, range);
    }
    if (sequence > range.max) {
      return;
    }
    if (sequence <= range.min) {
      return entries;
    }
    const sorted = (range.sorted ??= entries.toSorted((a, b) => {
      if (a.applicableThrough < b.applicableThrough) {
        return -1;
      }
      if (a.applicableThrough > b.applicableThrough) {
        return 1;
      }
      return 0;
    }));
    const low = lowerBound(sorted.length, (index) => {
      const entry = sorted[index];
      if (!entry) {
        throw new IcebergError('INTERNAL_ERROR', 'Missing indexed delete');
      }
      return entry.applicableThrough < sequence ? -1 : 0;
    });
    // Most-match groups can be checked in manifest order without a copy or a
    // second sort.
    if (low < sorted.length / 2) {
      return entries;
    }
    return sorted.slice(low).sort((a, b) => a.order - b.order);
  }

  forData(data: PlannedFile): PlannedFile[] {
    const sequence = data.dataSequenceNumber;
    const vectorSequence = this.vectorSequences.get(data.file.path);
    if (vectorSequence !== undefined && vectorSequence < sequence) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Deletion vector predates data file ${data.file.path}`,
      );
    }
    const result: PlannedFile[] = [];
    const global = this.candidates(this.global, sequence);
    if (global) {
      for (const { deletion, applicableThrough } of global) {
        if (
          sequence <= applicableThrough &&
          deletion.file.content === FileContent.EqualityDeletes &&
          this.matchesEquality(data.file, deletion.file)
        ) {
          result.push(deletion);
        }
      }
    }
    const partitions = this.bySpec.get(data.specId);
    const specific = this.candidates(this.byPath.get(data.file.path), sequence);
    if (!partitions && !specific) {
      return result;
    }
    const key = partitionKey(data.file.partition);
    const shared = this.candidates(partitions?.get(key), sequence);
    let sharedIndex = 0;
    let specificIndex = 0;
    // Preserve manifest order across partition-wide and file-specific deletes.
    while (true) {
      const nextShared = shared?.[sharedIndex];
      const nextSpecific = specific?.[specificIndex];
      let entry: typeof nextShared;
      if (
        nextSpecific &&
        (!nextShared || nextSpecific.order < nextShared.order)
      ) {
        entry = nextSpecific;
        specificIndex++;
      } else if (nextShared) {
        entry = nextShared;
        sharedIndex++;
      } else {
        break;
      }
      const { deletion } = entry;
      const file = deletion.file;
      const equality = file.content === FileContent.EqualityDeletes;
      if (sequence <= entry.applicableThrough) {
        if (equality && !this.matchesEquality(data.file, file)) {
          continue;
        }
        if (
          !equality &&
          data.file.deletionVector &&
          file.format !== 'PUFFIN'
        ) {
          continue;
        }
        if (entry === nextSpecific) {
          validatePositionDeletePartition(data, deletion, key);
        }
        result.push(deletion);
      }
    }
    return result;
  }
}
