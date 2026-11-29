import type { RestBatchScanOptions, RestCountRowsOptions }
  from './scan/types.js';
import { tableScanOutput } from '../../scan/table-output.js';
import type { ColumnOutput } from '../../scan/table-output.js';
import { deferredRead } from '../../io/file-io.js';
import { schemaFor } from '../../metadata/index.js';
import type { Schema, TableMetadata } from '../../metadata/index.js';
import type { RestScanOptions } from './scan/index.js';
import { scanNeedsCancellation } from '../../scan/options.js';
import type { ColumnBatch, ScanOutput } from '../../scan/output.js';

type SnapshotReader = <T>(
  options: RestScanOptions,
  output: (schema: Schema) => ScanOutput<T>,
) => Promise<AsyncGenerator<T, void, unknown>>;

export class RestTableReader {
  readonly #read: SnapshotReader;

  constructor(read: SnapshotReader) {
    this.#read = read;
  }

  scan(
    options: RestScanOptions = {},
  ): AsyncGenerator<Record<string, unknown>, unknown, unknown> {
    return deferredRead(
      options,
      async (settings) => {
        const { streamScanRows } = await import('../../scan/index.js');
        const read = this.#read;
        return streamScanRows(settings, async function* (output) {
          yield* await read(settings, () => output);
        });
      },
      scanNeedsCancellation(options),
    );
  }

  scanRowBatches(
    options: RestBatchScanOptions = {},
  ): AsyncGenerator<Record<string, unknown>[], void, unknown> {
    return deferredRead(
      options,
      async (settings) => {
        const { streamScanRowBatches } = await import('../../scan/index.js');
        const read = this.#read;
        return streamScanRowBatches(settings, async function* (output) {
          yield* await read(settings, () => output);
        });
      },
      scanNeedsCancellation(options),
    );
  }

  scanColumns(
    options: RestBatchScanOptions = {},
  ): AsyncGenerator<ColumnBatch, void, unknown> {
    return deferredRead(
      options,
      async ({ batchSize, ...settings }) => {
        const { columnScanOutput } = await import('../../scan/output.js');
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
    output: ColumnOutput<T>,
  ): AsyncGenerator<T, void, unknown> {
    return deferredRead(options, (settings) =>
      this.#read(settings, (schema) => output(schema, settings)),
    );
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
  readonly #state: TableMetadata;
  readonly #reload: (signal?: AbortSignal) => Promise<RestTable>;

  constructor(
    read: SnapshotReader,
    state: TableMetadata,
    readonly metadataLocation: string,
    reload: (signal?: AbortSignal) => Promise<RestTable>,
  ) {
    super(read);
    this.#state = state;
    this.#reload = reload;
  }

  get metadata(): TableMetadata {
    return structuredClone(this.#state);
  }

  get schema(): Schema {
    return structuredClone(schemaFor(this.#state));
  }

  refresh(signal?: AbortSignal): Promise<RestTable> {
    return this.#reload(signal);
  }
}
