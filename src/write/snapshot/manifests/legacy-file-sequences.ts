import { fileReadSignal, readWholeFile } from '../../../io/files/file-io.js';
import type { FileIO } from '../../../io/files/file-io.js';
import { legacyFileSequence } from '../../../manifests/model.js';
import type { ManifestEntry } from '../../../manifests/index.js';
import { parseMetadata, snapshotsById } from '../../../metadata/index.js';
import type { TableMetadata } from '../../../metadata/index.js';

export class LegacyFileSequences {
  private snapshots?: ReturnType<typeof snapshotsById>;
  private history?: AsyncGenerator<void, void, unknown>;

  constructor(
    private readonly io: FileIO,
    private readonly table: TableMetadata,
  ) {}

  async recover(entries: ManifestEntry[]): Promise<ManifestEntry[]> {
    let recovered: ManifestEntry[] | undefined;
    for (const [index, entry] of entries.entries()) {
      const origin = entry[legacyFileSequence];
      const data = entry.dataSequenceNumber;
      if (origin == null || entry.fileSequenceNumber !== null || data == null) {
        continue;
      }
      const snapshots = (this.snapshots ??= snapshotsById(this.table));
      const snapshot = snapshots.get(origin);
      const sequence = snapshot
        ? snapshot['sequence-number'] ?? 0n
        : await this.findHistoricalSequence(origin);
      if (sequence !== undefined && sequence >= data) {
        (recovered ??= entries.slice())[index] = {
          ...entry, fileSequenceNumber: sequence,
        };
      }
    }
    return recovered ?? entries;
  }

  private async findHistoricalSequence(
    origin: bigint,
  ): Promise<bigint | undefined> {
    if (this.table['format-version'] !== 2) {
      return;
    }
    const history = (this.history ??= this.loadHistoricalSnapshots());
    while (!(await history.next()).done) {
      const snapshot = this.snapshots?.get(origin);
      if (snapshot) {
        return snapshot['sequence-number'] ?? 0n;
      }
    }
  }

  private async *loadHistoricalSnapshots() {
    const { table, io } = this;
    const uuid = table['table-uuid'];
    if (!uuid) {
      return;
    }
    const signal = fileReadSignal(io);
    const snapshots = (this.snapshots ??= snapshotsById(table));
    for (const { 'metadata-file': path } of
      (table['metadata-log'] ?? []).toReversed()) {
      try {
        const bytes = await readWholeFile(io, path, undefined, signal);
        const previous = parseMetadata(bytes, { expectedUuid: uuid });
        for (const snapshot of previous.snapshots ?? []) {
          const id = snapshot['snapshot-id'];
          if (!snapshots.has(id)) {
            snapshots.set(id, snapshot);
          }
        }
      } catch {
        signal?.throwIfAborted();
        // A metadata log can retain paths whose files are gone.
      }
      yield;
    }
  }
}
