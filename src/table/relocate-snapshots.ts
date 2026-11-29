import { TrackedContent } from '../manifests/wire.js';
import { IcebergError } from '../errors.js';
import { randomUUID } from 'node:crypto';
import { decodeMumblingBitmap } from '../deletes/mumbling-bitmap.js';
import { openVectorPuffin, puffinVectorBlob }
  from '../deletes/puffin-vector.js';
import {
  encryptionWriter,
  sealFile,
  wrapSnapshotKey,
} from '../encryption/index.js';
import type {
  EncryptionWriteOptions,
  EncryptionWriter,
} from '../encryption/index.js';
import type { FileIO } from '../io/file-io.js';
import { resolveMetadataPath } from '../metadata/location.js';
import type { Snapshot, TableMetadata } from '../metadata/index.js';
import { encodePuffin, puffinTableWriteLimits }
  from '../puffin/index.js';
import { defaultPuffinBytes } from '../puffin/format.js';
import { liveTracking, readV4Leaf, readV4Root }
  from '../manifests/v4/read-tree.js';
import { encodeV4Manifest } from '../manifests/v4/codec.js';
import type {
  V4DeletionVector,
  V4Manifest,
  V4TrackedFile,
} from '../manifests/v4/codec.js';
import { childLocation } from '../io/data-location.js';

interface RelocatedArtifact {
  path: string;
  bytes: Uint8Array;
  dependencies: string[];
}

type ManifestLocator = Pick<
  V4TrackedFile,
  'location' | 'fileSize' | 'keyMetadata'
>;

function dependencies(file: V4TrackedFile): string[] {
  return [
    file.location,
    ...(file.deletionVector ? [file.deletionVector.location] : []),
    ...(file.columnFiles?.map((column) => column.location) ?? []),
  ];
}

interface RelocateContext {
  io: FileIO;
  table: TableMetadata;
  root: string;
  absolute: (path: string) => string;
  writer: EncryptionWriter | undefined;
  artifacts: RelocatedArtifact[];
  leaves: Map<string, ManifestLocator | null>;
  vectors: Map<string, V4DeletionVector>;
}

async function copyVector(
  context: RelocateContext,
  vector: V4DeletionVector,
  dataPath: string,
): Promise<V4DeletionVector> {
  const { io, table, root, absolute, writer, artifacts, vectors } = context;
  const path = absolute(vector.location);
  const key = JSON.stringify([
    path,
    String(vector.offset),
    String(vector.sizeInBytes),
    String(vector.cardinality),
    dataPath,
    vector.keyMetadata && Buffer.from(vector.keyMetadata).toString('base64'),
  ]);
  const previous = vectors.get(key);
  if (previous) {
    return previous;
  }

  const writeLimits = puffinTableWriteLimits(table.properties);
  const puffin = await openVectorPuffin(io, {
    path, fileSize: 0n,
    ...(vector.keyMetadata && { keyMetadata: vector.keyMetadata }),
  }, {
    readLimits: {
      puffinBlobBytes: Math.max(defaultPuffinBytes, writeLimits.maxBlobBytes),
      puffinFooterBytes: Math.max(
        defaultPuffinBytes, writeLimits.maxFooterBytes,
      ),
    },
  });
  const { index, blob, reference } = puffinVectorBlob(puffin, {
    path, contentOffset: vector.offset, contentSize: vector.sizeInBytes,
    recordCount: vector.cardinality,
  });
  if (absolute(reference) !== dataPath) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Puffin deletion vector metadata does not match ${dataPath}`,
    );
  }
  if (reference === dataPath) {
    const retained = { ...vector, location: path };
    vectors.set(key, retained);
    return retained;
  }
  const { 'compression-codec': _codec, ...descriptor } = blob;
  const copied = encodePuffin(
    [
      {
        ...descriptor,
        data: await puffin.readBlob(index),
        properties: { ...blob.properties, 'referenced-data-file': dataPath },
      },
    ],
    {
      ...writeLimits,
      ...(puffin.properties && { properties: puffin.properties }),
    },
  );
  const stored = copied.blobs[0];
  if (!stored) {
    throw new IcebergError(
      'INTERNAL_ERROR',
      'Missing relocated deletion vector',
    );
  }
  if (vector.keyMetadata && !writer) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'Relocating an encrypted deletion vector requires table encryption',
    );
  }
  const sealed = sealFile(copied.bytes, writer);
  const location = childLocation(root, `relocated-dv-${randomUUID()}.puffin`);
  const result = {
    location,
    offset: stored.offset,
    sizeInBytes: stored.length,
    cardinality: vector.cardinality,
    keyMetadata: sealed.keyMetadata ?? undefined,
  };
  vectors.set(key, result);
  artifacts.push({ path: location, bytes: sealed.bytes, dependencies: [] });
  return result;
}

async function rebase(
  context: RelocateContext,
  file: V4TrackedFile,
  masked = false,
): Promise<V4TrackedFile> {
  const { absolute } = context;
  if (dependencies(file).every((path) => absolute(path) === path)) {
    return file;
  }
  const location = absolute(file.location);
  const columnFiles = file.columnFiles?.map((column) => ({
    ...column,
    location: absolute(column.location),
  }));
  if (file.contentType !== TrackedContent.Data) {
    return { ...file, location, columnFiles };
  }
  const vector = file.deletionVector;
  const deletionVector =
    vector &&
    (masked || !liveTracking(file) || location === file.location
      ? { ...vector, location: absolute(vector.location) }
      : await copyVector(context, vector, location));
  return {
    ...file,
    location,
    deletionVector,
    columnFiles,
  };
}

function copyManifest(
  { root, writer, artifacts }: RelocateContext,
  manifest: V4Manifest,
  files: V4TrackedFile[],
  prefix: string,
): ManifestLocator {
  const path = childLocation(root, `${prefix}-${randomUUID()}.parquet`);
  const sealed = sealFile(encodeV4Manifest(files, manifest), writer);
  artifacts.push({
    path,
    bytes: sealed.bytes,
    dependencies: files.flatMap(dependencies),
  });
  return {
    location: path,
    fileSize: BigInt(sealed.bytes.byteLength),
    keyMetadata: sealed.keyMetadata ?? undefined,
  };
}

async function copyLeaf(
  context: RelocateContext,
  file: V4TrackedFile,
): Promise<ManifestLocator | null> {
  const { io, table, absolute, leaves } = context;
  const location = absolute(file.location);
  const bitmap = file.manifestInfo?.dv;
  const key = JSON.stringify([
    location,
    String(file.fileSize),
    file.keyMetadata && Buffer.from(file.keyMetadata).toString('base64'),
    bitmap && Buffer.from(bitmap).toString('base64'),
    file.columnFiles?.map((column) => [
      column.location,
      column.fieldIds,
      String(column.fileSize),
      column.fileFormat,
      column.keyMetadata &&
        Buffer.from(column.keyMetadata).toString('base64'),
    ]),
  ]);
  const known = leaves.get(key);
  if (known !== undefined) {
    return known;
  }
  const manifest = await readV4Leaf(io, table, file);
  const mask = bitmap && decodeMumblingBitmap(bitmap);
  const files: V4TrackedFile[] = [];
  for (const [index, entry] of manifest.files.entries()) {
    files.push(await rebase(context, entry, mask?.has(BigInt(index))));
  }
  const copied =
    file.columnFiles?.length ||
    files.some((entry, index) => entry !== manifest.files[index])
      ? copyManifest(context, manifest, files, 'relocated-leaf')
      : null;
  leaves.set(key, copied);
  return copied;
}

/**
 * Preserves metadata path resolution under a new table base by copying affected
 * immutable manifests.
 */
export async function relocateV4Snapshots(
  io: FileIO,
  table: TableMetadata,
  root: string,
  kms?: EncryptionWriteOptions,
): Promise<{
  table: TableMetadata;
  artifacts: RelocatedArtifact[];
}> {
  const absolute = (path: string) => resolveMetadataPath(table.location, path);
  const writer = encryptionWriter(table, kms);
  const artifacts: RelocatedArtifact[] = [];
  const leaves = new Map<string, ManifestLocator | null>();
  const vectors = new Map<string, V4DeletionVector>();

  const context: RelocateContext = {
    io, table, root, absolute, writer, artifacts, leaves, vectors,
  };
  let metadata = table;
  const snapshots: Snapshot[] = [];
  for (const snapshot of table.snapshots ?? []) {
    if (snapshot['root-manifest'] === undefined) {
      snapshots.push(snapshot);
      continue;
    }
    const manifest = await readV4Root(io, table, snapshot, kms);
    const files: V4TrackedFile[] = [];
    for (const file of manifest.files) {
      const resolved = await rebase(context, file);
      const relocated =
        file.manifestInfo?.formatVersion === 4 && liveTracking(file)
          ? await copyLeaf(context, file)
          : null;
      files.push(
        relocated === null
          ? resolved
          : { ...resolved, ...relocated, columnFiles: undefined },
      );
    }
    if (!files.some((entry, index) => entry !== manifest.files[index])) {
      snapshots.push(snapshot);
      continue;
    }
    const copied = copyManifest(
      context,
      manifest,
      files,
      `relocated-snap-${snapshot['snapshot-id']}`,
    );
    const relocated = { ...snapshot, 'root-manifest': copied.location };
    if (writer && copied.keyMetadata) {
      const keys = await wrapSnapshotKey(metadata, copied.keyMetadata, writer);
      metadata = {
        ...metadata,
        'encryption-keys': [
          ...(metadata['encryption-keys'] ?? []),
          ...keys.added,
        ],
      };
      relocated['key-id'] = keys.keyId;
    }
    snapshots.push(relocated);
  }
  return { table: { ...metadata, snapshots }, artifacts };
}
