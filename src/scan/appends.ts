import {
  hasLegacySpecs, recoverLegacySpecs,
} from '../manifests/legacy-specs.js';
import type { FileIO } from '../io/file-io.js';
import type { IncrementalAppendScanOptions } from './incremental.js';
import { schemaFor } from '../metadata/index.js';
import type { TableMetadata } from '../metadata/index.js';
import { dataPlanningPredicate } from './metadata-columns.js';
import type { ScanOutput } from './output.js';
import { cancellableScan, scanPlannedOutput, streamScanRows } from './index.js';
import type { Row, RowStream } from '../rows/index.js';

export function scanAppends<TRow extends object = Row>(
  io: FileIO,
  metadata: TableMetadata,
  options: IncrementalAppendScanOptions<TRow> = {},
): RowStream<TRow> {
  return cancellableScan(options as IncrementalAppendScanOptions, (settings) =>
    streamScanRows(settings, async function* <T>(output: ScanOutput<T>) {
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
  ) as unknown as RowStream<TRow>;
}
