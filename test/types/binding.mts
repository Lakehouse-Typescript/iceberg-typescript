import {
  bindTable, createMetadata, defineSchema, isTransactionalCatalog, optional,
  required,
  type Catalog, type FileIO, type IcebergTable, type ReadableCatalogTable,
  type RegisterableCatalog, type RegisterableViewCatalog,
  type RenamableViewCatalog, type RestCatalog, type UnregisterableCatalog,
  type SchemaInput, type SchemaRow, type TransactionalCatalog,
} from 'iceberg-typescript';
import {
  LocalTable, type CreateLocalTableOptions, type LocalTableInstance,
} from 'iceberg-typescript/table';
import type { PostgreSQLCatalog, SQLiteCatalog }
  from 'iceberg-typescript/catalog-sql';
import { decodeAvroFile, decodeRows, encodeRows, decodeAvro }
  from 'iceberg-typescript/avro';
import { decodeOrc, decodeOrcFile } from 'iceberg-typescript/orc';
import {
  decodeParquet, decodeParquetFile, decodeParquetFileRows, encodeParquet,
  type ParquetFileReadOptions,
} from 'iceberg-typescript/parquet';
import {
  scanAppends, scanColumns, scanRowBatches, scanRows,
} from 'iceberg-typescript/scan';
import type { RangeFile } from 'iceberg-typescript/storage';

const schema = defineSchema([
  required('id', 'long'),
  optional('message', 'string'),
]);
type Event = SchemaRow<typeof schema>;
const vectors = defineSchema([
  required('floats', 'vector(float32, 3)'),
  required('integers', 'vector(int64, 2)'),
]);

export const vectorRow = {
  floats: [1, 2, 3], integers: [1n, 2n],
} satisfies SchemaRow<typeof vectors>;

declare const local: LocalTableInstance;
declare const iceberg: IcebergTable;
declare const readable: ReadableCatalogTable;
declare const catalog: Catalog;
declare const rest: RestCatalog;
declare const sqlite: SQLiteCatalog;
declare const postgres: PostgreSQLCatalog;

export async function boundOperations() {
  const options: CreateLocalTableOptions = { formatVersion: 3 };
  const created = await LocalTable.createBound('events', schema, options);
  const written = await created.append([{ id: 7n }]);
  for await (const row of written.scan().select(['id'])) {
    const id: bigint = row.id;
    // @ts-expect-error The scan only selected id.
    void row.message;
    void id;
  }
  // @ts-expect-error Creation requires a schema from defineSchema.
  await LocalTable.createBound('events', { ...schema });
  // @ts-expect-error The declared column uses bigint.
  await created.append([{ id: 7 }]);
  // @ts-expect-error Appending preserves checked column names.
  written.scan().select(['missing']);
  const reopened = await LocalTable.openBound('events', schema);
  const typed: AsyncIterable<Event, unknown, unknown> = reopened.scan();
  void typed;
  // @ts-expect-error Reopening keeps the declared bigint input.
  await reopened.append([{ id: 7 }]);
  // @ts-expect-error The projection uses the fields in the binding.
  reopened.scan().select(['missing']);
  const bound = bindTable(local, schema);
  const rows: AsyncIterable<Event, unknown, unknown> = bound.scan();
  const next = await bound.append([{ id: 1n, message: 'hello' }]);
  const guarded = await next.appendIfHeadUnchanged([{ id: 2n }]);
  const refreshed = await guarded.refresh();
  // @ts-expect-error Guarded appends use the bound row type.
  await bound.appendIfHeadUnchanged([{ id: 'wrong' }]);
  // @ts-expect-error The handle supplies the snapshot.
  await bound.appendIfHeadUnchanged([], { expectedSnapshotId: null });
  // @ts-expect-error Read-only handles expose only reads.
  await bindTable(readable, schema).appendIfHeadUnchanged([]);
  const projected: AsyncIterable<{ id: bigint }, unknown, unknown> =
    refreshed.scan().select(['id']);
  for await (const row of refreshed.scan({ columns: ['id'] })) {
    const id: bigint = row.id;
    // @ts-expect-error Selected rows contain only the requested fields.
    const message = row.message;
    void [id, message];
  }
  const files = await bindTable(iceberg, schema).scan()
    .select(['id']).planFiles();
  // @ts-expect-error Row values come from the schema.
  await bound.append([{ id: 'wrong' }]);
  // @ts-expect-error A required field is missing.
  await bound.append([{ message: 'hello' }]);
  // @ts-expect-error A filter cannot require a field outside the schema.
  bound.scan({ filter: (row: Event & { secret: string }) => !!row.secret });
  // @ts-expect-error Updated options use the same row type.
  bound.scan().withOptions({ filter: (row: Event & { secret: string }) =>
    !!row.secret });
  // @ts-expect-error Read-only handles do not gain write operations.
  bindTable(readable, schema).append([{ id: 1n }]);
  // @ts-expect-error Callers cannot assert an arbitrary scan row type.
  local.scan<Event>();
  return [rows, projected, files];
}

export function schemaInputs() {
  const input: SchemaInput = schema;
  // @ts-expect-error Defined schemas are immutable.
  schema.fields = [];
  // @ts-expect-error Binding requires the original defined schema.
  bindTable(local, { ...schema });
  return [input,
    catalog.createTable({ namespace: ['ns'], name: 'events' }, schema),
    local.updateSchema(schema)];
}

export function transactions() {
  const catalogs: TransactionalCatalog[] = [rest, sqlite, postgres];
  if (isTransactionalCatalog(catalog)) {
    const id = { namespace: ['ns'], name: 'events' };
    return catalog.transaction([id], async (tx) => {
      await tx.table(id).append([{ id: 1n }]);
    });
  }
  return catalogs;
}

export function catalogCapabilities() {
  const register: RegisterableCatalog[] = [rest, sqlite, postgres];
  const unregister: UnregisterableCatalog[] = [rest, sqlite, postgres];
  const views: RegisterableViewCatalog[] = [rest, sqlite, postgres];
  const renames: RenamableViewCatalog[] = [rest, sqlite, postgres];
  return [register, unregister, views, renames];
}

export function codecAndScanInputs(
  io: FileIO, file: RangeFile, bytes: Uint8Array,
) {
  const metadata = createMetadata('file:///table', schema);
  const container = decodeAvro(encodeRows(schema, [{ id: 1n }]));
  const selection = {
    where: { op: 'gte', column: 'id', value: 2n },
    columns: ['message'], limit: 10,
  } satisfies ParquetFileReadOptions;
  // @ts-expect-error Low-level scans infer values from metadata.
  scanRows<Event>(io, metadata);
  return [
    decodeRows(container, schema), decodeAvroFile(file, schema),
    decodeOrc(bytes, schema), decodeOrcFile(file, schema),
    decodeParquet(bytes, schema, selection),
    decodeParquetFile(file, schema, selection),
    decodeParquetFileRows(file, schema, selection),
    decodeParquetFileRows(file, schema), encodeParquet(schema, [{ id: 1n }]),
    scanRows(io, metadata), scanRowBatches(io, metadata),
    scanColumns(io, metadata), scanAppends(io, metadata),
  ];
}

export async function inferCreatedTable(path: string, dynamic: SchemaInput) {
  const created = await LocalTable.create(path, schema);
  const written = await created.append([{ id: 1n }]);
  await written.append([{ id: 2n, message: 'next' }]);
  // @ts-expect-error The literal schema requires a bigint.
  await created.append([{ id: 'wrong' }]);
  // @ts-expect-error The inferred contract survives an append.
  await written.append([{ message: 'missing id' }]);
  const fromMetadata = await LocalTable.create(path, dynamic);
  await fromMetadata.append([{ key: 'dynamic' }]);
}
