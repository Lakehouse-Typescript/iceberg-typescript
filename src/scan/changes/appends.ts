import {
  hasLegacySpecs, recoverLegacySpecs,
} from '../../manifests/legacy-specs.js';
import { IcebergError } from '../../errors.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { IncrementalAppendScanOptions } from './incremental.js';
import { schemaFor } from '../../metadata/index.js';
import type { TableMetadata } from '../../metadata/index.js';
import { dataPlanningPredicate } from '../metadata/columns.js';
import type { ScanOutput } from '../output/index.js';
import {
  cancellableScan, scanPlannedOutput, streamScanRows,
} from '../index.js';
import type { Row, RowStream } from '../../rows/index.js';

const incrementalAppendOptionNames = new Set([
  'where', 'encryption', 'caseSensitive', 'functions', 'readLimits',
  'verifyManifests', 'fromSnapshotExclusive', 'fromSnapshotInclusive',
  'toSnapshot', 'branch', 'columns', 'lineage', 'orc', 'signal',
  'fileConcurrency', 'rowGroupConcurrency', 'limit', 'minRowsRequested',
  'filter',
]);

export function validateIncrementalAppendOptions(
  options: object,
  additionalNames: readonly string[] = [],
): void {
  const allowed = additionalNames.length
    ? new Set([...incrementalAppendOptionNames, ...additionalNames])
    : incrementalAppendOptionNames;
  const unknown = Object.keys(options).find((key) => !allowed.has(key));
  if (unknown !== undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT', `Unknown scanAppends option: ${unknown}`,
    );
  }
}

export function scanAppends<TRow extends object = Row>(
  io: FileIO,
  metadata: TableMetadata,
  options: IncrementalAppendScanOptions<TRow> = {},
): RowStream {
  return cancellableScan(options, (settings) =>
    streamScanRows(settings, async function* <T>(output: ScanOutput<T>) {
      validateIncrementalAppendOptions(options);
      settings.signal?.throwIfAborted();
      const {
        appendSnapshots, planIncrementalSnapshots, selectIncrementalSnapshots,
      } = await import('./incremental.js');
      settings.signal?.throwIfAborted();
      const snapshots = appendSnapshots(
        selectIncrementalSnapshots(metadata, settings),
      );
      const table = hasLegacySpecs(metadata)
        ? await recoverLegacySpecs(io, metadata, { ...settings, snapshots })
        : metadata;
      if (!snapshots.length && !settings.where) {
        return;
      }
      const schema = schemaFor(table);
      const filter = dataPlanningPredicate(
        schema, settings.where, settings.caseSensitive,
      );
      const planning = filter === settings.where ? settings : { ...settings };
      if (planning !== settings) {
        if (filter) {
          planning.where = filter;
        } else {
          delete planning.where;
        }
      }
      yield* scanPlannedOutput(
        io,
        table,
        schema,
        settings,
        output,
        (scoped) =>
          planIncrementalSnapshots(scoped, table, planning, snapshots),
        snapshots,
      );
    }),
  );
}
