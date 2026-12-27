import {
  bindTable,
  defineSchema,
  required,
  type Catalog,
  type RestCatalog,
  type RestCatalogOptions,
  type Row,
  type RestTable,
} from 'iceberg-typescript';
import { type PartitionWriterOptions } from 'iceberg-typescript/table';
import { type SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import {
  type Namespace,
  type RestTableResponse,
  type TableCommit,
  type TableUpdate,
} from 'iceberg-typescript/rest';
import { type Snapshot } from 'iceberg-typescript/metadata';
import type { IcebergRestServerCatalog } from 'iceberg-typescript/server';

type ExpectFalse<T extends false> = T;
type Assignable<From, To> = From extends To ? true : false;
type AddSnapshot = Extract<TableUpdate, { action: 'add-snapshot' }>;

const namespaces: readonly Namespace[] = [['analytics'], ['finance']];
export const readonlyNamespaceCatalog: Pick<
  IcebergRestServerCatalog,
  'listNamespaces'
> = {
  listNamespaces: async () => namespaces,
};

type OAuth = {
  tokenUrl: string;
  clientId: string;
  clientSecret: string;
};
export type RejectMixedAuthentication = ExpectFalse<
  Assignable<{ token: string; oauth2: OAuth }, RestCatalogOptions>
>;
export type RejectClusteredWriterLimit = ExpectFalse<
  Assignable<{ mode: 'clustered'; maxOpenFiles: 2 }, PartitionWriterOptions>
>;
export type RejectSnapshotWithoutManifests = ExpectFalse<
  Assignable<
    {
      action: 'add-snapshot';
      snapshot: { 'snapshot-id': bigint; 'timestamp-ms': number };
    },
    AddSnapshot
  >
>;
export type RejectSnapshotWithoutTimestamp = ExpectFalse<
  Assignable<
    {
      action: 'add-snapshot';
      snapshot: { 'snapshot-id': bigint; 'manifest-list': string };
    },
    AddSnapshot
  >
>;
export type RejectStringSnapshotId = ExpectFalse<
  Assignable<
    {
      action: 'add-snapshot';
      snapshot: {
        'snapshot-id': string;
        'timestamp-ms': number;
        'manifest-list': string;
      };
    },
    AddSnapshot
  >
>;

export const oauth = {
  oauth2: {
    tokenUrl: 'https://catalog.example/v1/oauth/tokens',
    clientId: 'client',
    clientSecret: 'secret',
    tokenHeaders: { 'Polaris-Realm': 'analytics' },
  },
  accessDelegation: ['vended-credentials', 'remote-signing'],
} satisfies RestCatalogOptions;
export const bearer = {
  token: async () => 'access-token',
} satisfies RestCatalogOptions;

const manifests: readonly string[] = ['file:///warehouse/manifest.avro'];
export const legacy = {
  'snapshot-id': 1n,
  'timestamp-ms': 1_730_000_000_000,
  manifests,
} satisfies Snapshot;
export const commit: TableCommit = {
  identifier: { namespace: ['analytics'], name: 'events' },
  requirements: [
    { type: 'assert-table-uuid', uuid: '1d72ba2b-a9eb-4b17-8db9-ec23c6e9569f' },
  ],
  updates: [
    { action: 'add-snapshot', snapshot: legacy },
    {
      action: 'add-snapshot',
      snapshot: {
        'snapshot-id': 2,
        'timestamp-ms': 1_730_000_000_001,
        'manifest-list': 'file:///warehouse/snapshot.avro',
      },
    },
  ],
};

export async function commitFromConsumer(catalog: RestCatalog) {
  return await catalog.commitTable(commit);
}

export function runSingleTableTransaction(
  catalog: RestCatalog,
): Promise<RestTableResponse> {
  return catalog.transaction(commit.identifier, async (tx) => {
    await tx.append([{ id: 7n }], {
      partitionWriter: { mode: 'bounded', maxOpenFiles: 16 },
    });
  });
}

export function runMultiTableTransaction(
  catalog: RestCatalog,
): Promise<RestTableResponse[]> {
  return catalog.transaction([commit.identifier], async (tx) => {
    await tx.table(commit.identifier).append([{ id: 7n }]);
  });
}

interface Event {
  id: bigint;
  label: string;
}

export async function appendAndScan(
  catalog: RestCatalog | SQLiteCatalog,
  local: SQLiteCatalog,
  rows: readonly Event[],
) {
  const writable = await local.loadTable(commit.identifier);
  await writable.append(rows);
  const loaded = await catalog.loadTable(commit.identifier);
  for await (const row of loaded.scan({ columns: ['id'] })) {
    return row.id;
  }
}

export async function loadRestTable(catalog: RestCatalog): Promise<RestTable> {
  return catalog.loadTable(commit.identifier);
}

export async function editCatalogTable(catalog: Catalog, signal: AbortSignal) {
  const table = await catalog.loadTable(commit.identifier, { signal });
  const schema = await table.updateSchema(
    (edit) => edit.addColumn('label', 'string'), { signal },
  );
  const properties = await schema.updateProperties({ owner: 'app' }, [], {
    signal,
  });
  return properties.updatePartitionSpec([], {
    expectedSpecId: properties.spec()['spec-id'],
    signal,
  });
}

export function typedRestScanOutputs(
  catalog: RestCatalog,
  table: RestTable,
) {
  const bound = bindTable(table, defineSchema([
    required('id', 'long'), required('label', 'string'),
  ]));
  const scan = bound.scan({ filter: (row) => row.id > 0n });
  const count: Promise<bigint> = bound.countRows({
    planning: 'client', filter: (row) => row.id > 0n,
  });
  void count;
  // @ts-expect-error REST exposes counts and keeps aggregation server-specific.
  bound.aggregate([{ op: 'count' }]);
  const iterable: AsyncIterable<Event, unknown, unknown> = scan;
  const next: Promise<IteratorResult<Event, unknown>> = scan.next();
  const rows: AsyncGenerator<Event, unknown, unknown> = scan.rows();
  const batches: AsyncGenerator<Event[], void, unknown> = scan.rowBatches();
  const directBatches: AsyncGenerator<Event[], void, unknown> =
    bound.scan().rowBatches();
  const appends: AsyncGenerator<Row, unknown, unknown> =
    catalog.scanAppends(commit.identifier);
  // @ts-expect-error REST scans do not expose file planning.
  scan.planFiles();
  return [iterable, next, rows, batches, directBatches, appends];
}
