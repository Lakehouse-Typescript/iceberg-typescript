import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  IcebergError,
  IcebergTable as RootTable,
  getIcebergErrorCode,
  RestCatalog as RootRestCatalog,
} from 'iceberg-typescript';
import type { RestTableReader } from 'iceberg-typescript/arrow';
import {
  decodeAvroFile,
  type AvroReadProjection,
} from 'iceberg-typescript/avro';
import type { R2EndpointOptions } from 'iceberg-typescript/basin';
import {
  metadataCodec,
  metadataReferences,
  type CatalogNamespaceLocation,
  type CatalogPageRequest,
  type LocalTableCommitStore,
  type LocalTableVersion,
  type MetadataHistoryChange,
  type StorageLocationPathCache,
} from 'iceberg-typescript/catalog-sql';
import {
  createAzureFileIO,
  type AzureFileIOOptions,
  type ObjectStoreFileIO as AzureObjectStoreFileIO,
} from 'iceberg-typescript/azure';
import {
  createGcsFileIO,
  type GcsFileIOOptions,
  type ObjectStoreFileIO as GcsObjectStoreFileIO,
} from 'iceberg-typescript/gcs';
import { connectGlueCatalog } from 'iceberg-typescript/glue';
import {
  compact,
  expireSnapshots,
  planCompaction,
  removeOrphanFiles,
} from 'iceberg-typescript/maintenance';
import {
  commitDistributedCompaction,
  compactionResultsToFileDelta,
  parseCompactionGroupResult,
  parseCompactionPlan,
  serializeCompactionGroupResult,
  serializeCompactionPlan,
} from 'iceberg-typescript/maintenance/distributed';
import { readManifestList } from 'iceberg-typescript/manifests';
import { parseMetadata, selectSnapshot } from 'iceberg-typescript/metadata';
import type { Schema } from 'iceberg-typescript/metadata';
import { decodeOrcFile } from 'iceberg-typescript/orc';
import {
  decodeParquetFile,
  decodeParquetFileRows,
} from 'iceberg-typescript/parquet';
import type {
  ParquetReadAheadLimitOptions,
  ParquetReadProjection,
  RangeFile,
  RangeReadLimitOptions,
} from 'iceberg-typescript/parquet';
import { RestCatalog } from 'iceberg-typescript/rest';
import { createS3FileIO } from 'iceberg-typescript/s3';
import type { S3FileIOOptions } from 'iceberg-typescript/s3';
import { IcebergTable, LocalTable } from 'iceberg-typescript/table';
import { compressZstd } from 'iceberg-typescript/zstd';
import {
  createHttpFileIO,
  parseIcebergJson,
  stringifyIcebergJson,
} from 'iceberg-typescript/web';
import type { FileIO as WebFileIO } from 'iceberg-typescript/web';
import {
  localFileIO,
  type CoreWritableFileIO,
  type FileLocations,
  type ObjectStoreFileIO as StorageObjectStoreFileIO,
  type StagedFileWriter,
} from 'iceberg-typescript/storage';
import type { WritableFileIO } from 'iceberg-typescript';

export const openLocalTable = (path: string) => LocalTable.open(path);
export const compactLocalTable = (table: LocalTable) => compact(table);
export const decodeParquetRows = (file: RangeFile, schema: Schema) =>
  decodeParquetFileRows(file, schema);
export const parquetReadOptions = {
  readLimits: {
    inFlightReadBytes: 1024,
    readAheadBufferBytes: 1024,
  },
} satisfies ParquetReadProjection<
  ParquetReadAheadLimitOptions & RangeReadLimitOptions
>;
export const openRestCatalog = (endpoint: string) =>
  RestCatalog.connect(endpoint);
export type PublicEntryTypes = {
  arrow: RestTableReader;
  avro: AvroReadProjection;
  azure: AzureObjectStoreFileIO;
  basin: R2EndpointOptions;
  catalogNamespaceLocation: CatalogNamespaceLocation;
  catalogPageRequest: CatalogPageRequest;
  fileLocations: FileLocations;
  gcs: GcsObjectStoreFileIO;
  localTableCommitStore: LocalTableCommitStore;
  localTableVersion: LocalTableVersion;
  metadataCodec: ReturnType<typeof metadataCodec>;
  metadataHistoryChange: MetadataHistoryChange;
  metadataReferences: typeof metadataReferences;
  storageFileIO: CoreWritableFileIO;
  storageLocationPathCache: StorageLocationPathCache;
  storageObjectStore: StorageObjectStoreFileIO;
};

const error = new IcebergError('COMMIT_CONFLICT', 'Commit rejected');
assert.equal(getIcebergErrorCode(error), 'COMMIT_CONFLICT');
assert.equal(IcebergTable, RootTable);
assert.equal(RestCatalog, RootRestCatalog);
assert.equal(typeof metadataCodec, 'function');
assert.equal(typeof metadataReferences, 'function');
const zstdFrame: Uint8Array = compressZstd(new Uint8Array([42]));
assert.deepEqual(zstdFrame.subarray(0, 4), Uint8Array.of(40, 181, 47, 253));

const webStorage: WebFileIO = createHttpFileIO();
assert.equal(typeof webStorage.readRange, 'function');
assert.equal(
  parseIcebergJson(stringifyIcebergJson(9_007_199_254_740_993n)),
  9_007_199_254_740_993n,
);

const schema: Schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const directory = await mkdtemp(join(tmpdir(), 'iceberg-consumer-'));
try {
  const storage: WritableFileIO = localFileIO;
  const path = join(directory, 'staged');
  const writer: StagedFileWriter | undefined =
    await storage.createWriter?.(path);
  assert.ok(writer);
  await writer.append(Uint8Array.of(42));
  await writer.finish();
  assert.deepEqual(new Uint8Array(await storage.read(path)), Uint8Array.of(42));
  await writer.abort();

  const localTableEntry = LocalTable;
  const empty = await LocalTable.create(join(directory, 'table'), schema, {
    formatVersion: 3,
  });
  assert.equal(empty.constructor, LocalTable);
  assert.ok(empty instanceof localTableEntry);
  assert.equal(localTableEntry.prototype, LocalTable.prototype);
  const id = 9_007_199_254_740_993n;
  const written = await empty.append([{ id }]);
  const table = await LocalTable.open(written.directory);
  const metadata = parseMetadata(await storage.read(table.metadataLocation));
  const manifestList = selectSnapshot(metadata)?.['manifest-list'];
  assert.ok(manifestList);
  assert.equal(
    readManifestList(await storage.read(manifestList))[0]?.addedFilesCount,
    1,
  );
  assert.equal(await table.countRows(), 1n);
  const readOnly = await IcebergTable.fromMetadata(
    table.metadataLocation,
    storage,
  );
  assert.equal(readOnly.schema.fields[0]?.name, 'id');
  const compaction = await planCompaction(readOnly);
  const restoredPlan = parseCompactionPlan(serializeCompactionPlan(compaction));
  assert.equal(restoredPlan.planId, compaction.planId);
  assert.equal(typeof commitDistributedCompaction, 'function');
  assert.equal(typeof compactionResultsToFileDelta, 'function');
  assert.equal(typeof parseCompactionGroupResult, 'function');
  assert.equal(typeof serializeCompactionGroupResult, 'function');
  assert.equal(
    compaction.snapshotId,
    selectSnapshot(metadata)?.['snapshot-id'],
  );
  assert.equal((await compact(table)).metadataLocation, table.metadataLocation);
  assert.equal(
    (await expireSnapshots(table, { retainLast: 1 })).metadataLocation,
    table.metadataLocation,
  );
  assert.deepEqual(
    (await removeOrphanFiles(table, { dryRun: true })).deleted,
    [],
  );
  const rows: unknown[] = [];
  for await (const row of table.scan()) {
    rows.push(row.id);
  }
  assert.deepEqual(rows, [id]);
  const avro = await table.append([{ id }], { format: 'avro' });
  const orc = await avro.append([{ id }], { format: 'orc' });
  for (const { file } of await orc.planFiles()) {
    const bytes = Buffer.from(await storage.read(file.path));
    const range = {
      size: bytes.length,
      async read(offset: number, length: number) {
        return bytes.subarray(offset, offset + length);
      },
    };
    let decode;
    if (file.format === 'AVRO') {
      decode = decodeAvroFile;
    } else if (file.format === 'ORC') {
      decode = decodeOrcFile;
    } else {
      decode = decodeParquetFile;
      const window: RangeFile<Uint8Array> = {
        size: bytes.length,
        async read(offset, length) {
          return new Uint8Array(
            bytes.buffer,
            bytes.byteOffset + offset,
            length,
          );
        },
      };
      const preview = await decodeParquetFileRows(window, schema, { limit: 1 });
      assert.deepEqual(preview, [{ id }]);
    }
    const decoded = [];
    for await (const row of decode(range, schema)) {
      decoded.push(row);
    }
    assert.deepEqual(decoded, [{ id }]);
  }

  const s3: S3FileIOOptions = {};
  assert.throws(() => createS3FileIO(s3), {
    icebergCode: 'UNSUPPORTED_FEATURE',
    message: /npm install @aws-sdk\/client-s3/,
  });
  await assert.rejects(connectGlueCatalog({
    region: 'us-east-1',
    warehouse: '123456789012',
  }), {
    icebergCode: 'UNSUPPORTED_FEATURE',
    message: /npm install @smithy\//,
  });
  const gcs: GcsFileIOOptions = {};
  const azure: AzureFileIOOptions = {};
  for (const io of [
    createGcsFileIO(gcs),
    createAzureFileIO(azure),
  ]) {
    assert.equal(typeof io.read, 'function');
  }
} finally {
  await rm(directory, { recursive: true, force: true });
}
