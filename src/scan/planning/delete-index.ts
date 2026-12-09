import { requiredValue } from '../../required-value.js';
import {
  deleteAppliesThrough, deletePartitionMismatch, globalEqualityDelete,
} from '../../deletes/applicability.js';
import { partitionKey } from '../../values/index.js';
import { IcebergError } from '../../errors.js';
import type { EqualityDeleteMetrics } from '../metadata/equality-metrics.js';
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

function positionDeleteAppliesToPartition(
  data: PlannedFile,
  deletion: PlannedFile<ContentFile>,
  dataPartition: string,
): boolean {
  if (deletion.file.format === 'PUFFIN') {
    return positionDeletePartitionMatches(data, deletion, dataPartition);
  }
  validatePositionDeletePartition(data, deletion, dataPartition);
  return true;
}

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

export function positionDeletePartitionMatches(
  data: FileWithSpec,
  deletion: FileWithSpec,
  dataPartition = partitionKey(data.file.partition),
): boolean {
  return deletePartitionMismatch(data, deletion, dataPartition) === undefined;
}

export class ScanDeleteIndex {
  private readonly global: IndexedDelete[] = [];
  private readonly byPath = new Map<string, IndexedDelete[]>();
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
      const metricsType = requiredValue(
        this.equalityMetricsType,
        "matchesEquality this.equalityMetricsType value",
      );
      this.equalityMetrics = new metricsType(
        this.schema,
        this.sourceTypeChanges(),
      );
    }
    return this.equalityMetrics.mightMatch(data, deletion);
  }

  prepareEquality(): Promise<void> | undefined {
    if (this.hasEquality && !this.equalityMetricsType) {
      return import('../metadata/equality-metrics.js').then(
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
    if (!first || entries.length < 16) {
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
      const entry = requiredValue(sorted[index], "candidates sorted element");
      return entry.applicableThrough < sequence ? -1 : 0;
    });
    // Most-match groups can be checked in manifest order without a copy or a
    // second sort.
    if (low < sorted.length / 2) {
      return entries;
    }
    return sorted.slice(low).sort((a, b) => a.order - b.order);
  }

  private appliesToData(
    data: PlannedFile,
    entry: IndexedDelete,
    sequence: bigint,
    dataPartition: string,
    specific: IndexedDelete | undefined,
  ): boolean {
    const { deletion } = entry;
    const file = deletion.file;
    if (sequence > entry.applicableThrough) {
      return false;
    }
    const equality = file.content === FileContent.EqualityDeletes;
    if (equality && !this.matchesEquality(data.file, file)) {
      return false;
    }
    if (
      !equality && data.file.deletionVector && file.format !== 'PUFFIN'
    ) {
      return false;
    }
    return entry !== specific || positionDeleteAppliesToPartition(
      data, deletion, dataPartition,
    );
  }

  private validateVectorSequence(
    data: PlannedFile,
    entries: readonly IndexedDelete[] | undefined,
    dataPartition: string,
  ): void {
    for (const { deletion } of entries ?? []) {
      if (
        deletion.file.format === 'PUFFIN' &&
        deletion.dataSequenceNumber < data.dataSequenceNumber &&
        positionDeletePartitionMatches(data, deletion, dataPartition)
      ) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Deletion vector predates data file ${data.file.path}`,
        );
      }
    }
  }

  forData(data: PlannedFile): PlannedFile[] {
    const sequence = data.dataSequenceNumber;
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
    const specificEntries = this.byPath.get(data.file.path);
    if (!partitions && !specificEntries) {
      return result;
    }
    const key = partitionKey(data.file.partition);
    this.validateVectorSequence(data, specificEntries, key);
    const specific = this.candidates(specificEntries, sequence);
    const shared = this.candidates(partitions?.get(key), sequence);
    let sharedIndex = 0;
    let specificIndex = 0;
    // Preserve manifest order across partition-wide and file-specific deletes.
    for (;;) {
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
      if (!this.appliesToData(
        data, entry, sequence, key, nextSpecific,
      )) {
        continue;
      }
      result.push(entry.deletion);
    }
    return result;
  }
}
