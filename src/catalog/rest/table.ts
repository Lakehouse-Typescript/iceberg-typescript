import type { RestBatchScanOptions, RestCountRowsOptions }
  from './scan/types.js';
import { tableScanOutput } from '../../scan/output/table.js';
import type { ColumnOutput, LazyColumnOutput }
  from '../../scan/output/table.js';
import { deferredRead } from '../../io/files/file-io.js';
import { schemaFor } from '../../metadata/index.js';
import { frozenSnapshot } from '../../metadata/snapshot/frozen.js';
import type { DeepReadonly, Schema, TableMetadata }
  from '../../metadata/index.js';
import type { RestScanOptions } from './scan/index.js';
import { scanNeedsCancellation } from '../../scan/planning/options.js';
import { TableScan } from '../../scan/builder.js';
import type { ColumnBatch, ScanOutput } from '../../scan/output/index.js';
import type { Row, RowBatchStream, RowStream } from '../../rows/index.js';

type SnapshotReader = <T>(
  options: RestScanOptions<object>,
  output: (schema: Schema) => ScanOutput<T>,
) => Promise<AsyncGenerator<T, void, unknown>>;

export class RestTableReader {
  readonly #read: SnapshotReader;

  constructor(read: SnapshotReader) {
    this.#read = read;
  }

  scan<TRow extends object = Row>(
    options: RestBatchScanOptions<TRow> = {},
  ): TableScan<TRow, RestBatchScanOptions<TRow>> {
    return new TableScan({
      rows: <TOutput extends object = TRow>(
        settings: RestBatchScanOptions<TRow>,
      ) => this.scanRows<TRow, TOutput>(settings),
      rowBatches: <TOutput extends object = TRow>(
        settings: RestBatchScanOptions<TRow>,
      ) => this.scanRowBatches<TRow, TOutput>(settings),
      columns: (settings) => this.scanColumns(settings),
    }, options);
  }

  private scanRows<
    TRow extends object = Row,
    TOutput extends object = TRow,
  >(
    options: RestScanOptions<TRow> = {},
  ): RowStream<TOutput> {
    return deferredRead(
      options,
      async (settings) => {
        const { streamScanRows } = await import('../../scan/index.js');
        const read = this.#read;
        return streamScanRows<TRow, TOutput>(
          settings,
          async function* <T>(output: ScanOutput<T>) {
            yield* await read(settings, () => output);
          },
        );
      },
      scanNeedsCancellation(options),
    );
  }

  scanRowBatches<
    TRow extends object = Row,
    TOutput extends object = TRow,
  >(
    options: RestBatchScanOptions<TRow> = {},
  ): RowBatchStream<TOutput> {
    return deferredRead(
      options,
      async (settings) => {
        const { streamScanRowBatches } = await import('../../scan/index.js');
        const read = this.#read;
        return streamScanRowBatches<TRow, TOutput>(
          settings,
          async function* <T>(output: ScanOutput<T>) {
            yield* await read(settings, () => output);
          },
        );
      },
      scanNeedsCancellation(options),
    );
  }

  scanColumns<TRow extends object = Row>(
    options: RestBatchScanOptions<TRow> = {},
  ): AsyncGenerator<ColumnBatch, void, unknown> {
    return deferredRead(
      options,
      async ({ batchSize, ...settings }) => {
        const { columnScanOutput } = await import('../../scan/output/index.js');
        const output = columnScanOutput(
          batchSize,
          settings.signal,
          settings.limit,
        );
        return this.#read(settings, () => output);
      },
      scanNeedsCancellation(options),
    );
  }

  /** @internal */
  [tableScanOutput]<T>(
    options: RestBatchScanOptions,
    output: ColumnOutput<T> | LazyColumnOutput<T>,
  ): AsyncGenerator<T, void, unknown> {
    return deferredRead(options, async (settings) => {
      const makeOutput = typeof output === 'function'
        ? output : await output.load();
      return this.#read(settings, (schema) => makeOutput(schema, settings));
    });
  }

  async countRows(
    options: RestCountRowsOptions = {},
  ): Promise<bigint> {
    const settings = { ...options };
    const { countScanRows } = await import('../../scan/index.js');
    const read = this.#read;
    return countScanRows(settings, async function* (scoped, output) {
      yield* await read(scoped, () => output);
    });
  }
}

export class RestTable extends RestTableReader {
  readonly #metadataSnapshot: DeepReadonly<TableMetadata>;
  readonly #schemaSnapshot: DeepReadonly<Schema>;
  readonly #reload: (signal?: AbortSignal) => Promise<RestTable>;

  constructor(
    read: SnapshotReader,
    state: TableMetadata,
    readonly metadataLocation: string,
    reload: (signal?: AbortSignal) => Promise<RestTable>,
  ) {
    super(read);
    this.#metadataSnapshot = frozenSnapshot(state);
    const schema = schemaFor(this.#metadataSnapshot);
    this.#schemaSnapshot = Object.isFrozen(schema)
      ? schema
      : frozenSnapshot(schema);
    this.#reload = reload;
  }

  /** Cached metadata snapshot. Clone it before making edits. */
  get metadata(): DeepReadonly<TableMetadata> {
    return this.#metadataSnapshot;
  }

  /** Cached schema snapshot. Clone it before making edits. */
  get schema(): DeepReadonly<Schema> {
    return this.#schemaSnapshot;
  }

  refresh(signal?: AbortSignal): Promise<RestTable> {
    return this.#reload(signal);
  }
}
