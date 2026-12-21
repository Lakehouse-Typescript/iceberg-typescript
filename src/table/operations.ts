import type {
  DataFileDescriptor,
  DescribeDataFileOptions,
} from '../write/append/index.js';
import { deferredRead } from '../io/files/file-io.js';
import type { FileIO } from '../io/files/file-io.js';
import type {
  IncrementalAppendPlanOptions,
} from '../scan/changes/incremental.js';
import type { SchemaInput, TableMetadata } from '../metadata/index.js';
import { cloneSchema } from '../metadata/schema/schema.js';
import type {
  MetadataScanOptions,
  MetadataTableRows,
  MetadataTableType,
} from '../metadata-tables/index.js';
import type { OrcColumnEncryptionOptions } from '../orc/write/encryption.js';
import type {
  FileScanTask, ManifestPlanCounts,
} from '../scan/planning/index.js';

export async function describeDataFile(
  io: FileIO,
  table: TableMetadata,
  path: string,
  options?: DescribeDataFileOptions,
): Promise<DataFileDescriptor> {
  const { describeDataFile } = await import('../write/append/inspect.js');
  return describeDataFile(io, table, path, options);
}

export async function encodeEncryptedOrc(
  schema: SchemaInput,
  rows: readonly unknown[],
  options: OrcColumnEncryptionOptions,
  properties?: Readonly<Record<string, string>>,
) {
  const requested = cloneSchema(schema);
  const { encodeEncryptedOrc } = await import('../orc/write/index.js');
  return encodeEncryptedOrc(requested, rows, options, properties);
}

export async function planAppendFiles(
  io: FileIO,
  table: TableMetadata,
  options: IncrementalAppendPlanOptions = {},
  counts?: ManifestPlanCounts,
): Promise<FileScanTask[]> {
  const { planAppendFiles } = await import('../scan/changes/incremental.js');
  return planAppendFiles(io, table, options, counts);
}

export function scanMetadata<K extends MetadataTableType>(
  io: FileIO,
  table: TableMetadata,
  metadataLocation: string | undefined,
  type: K,
  options: MetadataScanOptions = {},
): AsyncGenerator<MetadataTableRows[K], void, unknown> {
  return deferredRead(options, async (scoped) =>
    (await import('../metadata-tables/index.js')).scanMetadata(
      io,
      table,
      metadataLocation,
      type,
      scoped,
    ),
  );
}
