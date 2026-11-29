import { IcebergError } from '../errors.js';
import type { FileIO } from '../io/file-io.js';
import { readMetadataArtifact } from '../io/local/file-io.js';
import type { ReadLimits } from '../io/read-limits.js';
import type { PartitionSpec, Schema, TableMetadata }
  from '../metadata/index.js';
import { decodeAvroManifest, readAvroManifestSchema }
  from './avro/read-entries.js';
import type {
  LoadedManifest,
  ManifestFile,
  ManifestReadDescriptor,
} from './model.js';

export async function readManifestBytes(
  io: FileIO,
  manifest: ManifestFile,
): Promise<Uint8Array> {
  const { path, keyMetadata, length } = manifest;
  if (keyMetadata != null) {
    const { readEncrypted } = await import('../encryption/stream.js');
    return readEncrypted(io, path, keyMetadata, length);
  }
  const bytes = await readMetadataArtifact(io, path, length);
  if (BigInt(bytes.length) !== length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected length for manifest ${path}`,
    );
  }
  return bytes;
}

export async function readManifestSchema(
  input: Uint8Array,
): Promise<Schema | undefined> {
  const { hasPlainParquetMagic } = await import('../parquet/format.js');
  if (hasPlainParquetMagic(input)) {
    const { readJavaPreviewParquetManifestSchema } =
      await import('./compat/java-preview.js');
    return readJavaPreviewParquetManifestSchema(input);
  }
  return readAvroManifestSchema(input);
}

export async function loadManifest(
  io: FileIO,
  descriptor: ManifestReadDescriptor,
  spec: PartitionSpec,
  rewriteTable?: TableMetadata,
  includeEmbeddedSchema = false,
  readLimits?: ReadLimits,
): Promise<LoadedManifest> {
  if (descriptor.decoded) {
    return descriptor.decoded;
  }
  const bytes = await readManifestBytes(io, descriptor);
  if (descriptor.preview) {
    const { hasPlainParquetMagic } = await import('../parquet/format.js');
    if (hasPlainParquetMagic(bytes)) {
      const { readJavaPreviewParquetManifest } =
        await import('./compat/java-preview.js');
      return readJavaPreviewParquetManifest(
        bytes, descriptor, spec, readLimits,
      );
    }
  }
  return decodeAvroManifest(
    bytes,
    descriptor,
    spec,
    rewriteTable,
    includeEmbeddedSchema,
    readLimits,
  );
}
