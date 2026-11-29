/** @module iceberg-typescript/arrow */

import { arrowScanOutput, type ArrowBatch } from '../arrow/index.js';
import type { TableIdentifier } from '../catalog/types.js';
import { cancellableReadIterator } from '../io/file-io.js';
import type { RestCatalog } from '../catalog/rest/catalog.js';
import type { RestBatchScanOptions } from '../catalog/rest/scan/types.js';
import type { RestTableReader } from '../catalog/rest/table.js';
import type { ColumnScanOptions } from '../scan/options.js';
import type { FileScanTask } from '../scan/planning.js';
import { catalogScanOutput, tableScanOutput } from '../scan/table-output.js';
import type { IcebergTable } from '../table/iceberg-table.js';

export type { ArrowBatch, ArrowColumns } from '../arrow/index.js';

type ArrowTable = IcebergTable<string | undefined> | RestTableReader;
type ArrowScanOptions = ColumnScanOptions | RestBatchScanOptions;

export function scanArrow(
  table: ArrowTable,
  options: ArrowScanOptions = {},
  tasks?: readonly FileScanTask[],
): AsyncGenerator<ArrowBatch, void, unknown> {
  return table[tableScanOutput](options, arrowScanOutput, tasks);
}

export function scanRestArrow(
  catalog: RestCatalog,
  id: TableIdentifier,
  options: RestBatchScanOptions = {},
): AsyncGenerator<ArrowBatch, void, unknown> {
  return catalog[catalogScanOutput](id, options, arrowScanOutput);
}

function streamArrowIPC(
  signal: AbortSignal | undefined,
  scan: (signal: AbortSignal) => AsyncGenerator<ArrowBatch, void, unknown>,
): AsyncGenerator<Uint8Array, void, unknown> {
  return cancellableReadIterator(signal, async function* (active) {
    active.throwIfAborted();
    const { writeArrowIPC } = await import('../arrow/ipc.js');
    yield* writeArrowIPC(scan(active), active);
  });
}

export function scanArrowIPC(
  table: ArrowTable,
  options: ArrowScanOptions = {},
  tasks?: readonly FileScanTask[],
): AsyncGenerator<Uint8Array, void, unknown> {
  return streamArrowIPC(options.signal, (signal) =>
    scanArrow(table, { ...options, signal }, tasks),
  );
}

export function scanRestArrowIPC(
  catalog: RestCatalog,
  id: TableIdentifier,
  options: RestBatchScanOptions = {},
): AsyncGenerator<Uint8Array, void, unknown> {
  return streamArrowIPC(options.signal, (signal) =>
    scanRestArrow(catalog, id, { ...options, signal }),
  );
}
