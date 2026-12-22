import { DATA_PATH } from '../../table/properties.js';
import { IcebergError } from '../../errors.js';
import { isAbsolute, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import type { Partition } from '../../manifests/model.js';
import { partitionTypes } from '../../manifests/partition-layout.js';
import { isUnpartitioned } from '../../metadata/index.js';
import type {
  PartitionSpec,
  Primitive,
  Schema,
  TableMetadata,
} from '../../metadata/index.js';
import {
  hasLocationScheme,
  literalHadoopPath,
  localFileLocation,
} from '../../metadata/location.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';
import { murmur3, partitionValueString } from '../../values/index.js';

const encodedByte = /%[\da-f]{2}/iu;

function escapePartition(value: string): string {
  return encodeURIComponent(value)
    .replace(
      /[!'()~]/g,
      (char) => '%' + char.charCodeAt(0).toString(16).toUpperCase(),
    )
    .replace(/%20/g, '+');
}

export function partitionDirectory(
  schema: Schema,
  spec: PartitionSpec,
  resolve?: TransformResolver,
): (partition: Partition) => string {
  if (isUnpartitioned(spec)) {
    return () => '';
  }
  return partitionPath(spec, partitionTypes(schema, spec, resolve));
}

export function partitionPath(
  spec: PartitionSpec,
  types: ReadonlyMap<string, Primitive>,
): (partition: Partition) => string {
  const fields = spec.fields.map((field) => {
    const type = types.get(field.name);
    if (!type) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown partition field ${field.name}`,
      );
    }
    return { ...field, type, key: escapePartition(field.name) };
  });
  return (partition) =>
    fields
      .map(
        ({ name, transform, type, key }) =>
          key +
          '=' +
          escapePartition(
            partitionValueString(type, transform, partition[name]),
          ),
      )
      .join('/');
}

export { literalHadoopPath } from '../../metadata/location.js';

export function resolveWriteRoot(
  tableLocation: string,
  configured: string,
): string {
  if (!configured) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Iceberg write location must not be empty',
    );
  }
  if (isAbsolute(configured)) {
    return localFileLocation(configured);
  }
  if (/^file:/i.test(configured)) {
    if (literalHadoopPath(configured) === undefined) {
      fileURLToPath(configured);
    }
    return configured;
  }
  if (hasLocationScheme(configured)) {
    return configured;
  }
  if (isAbsolute(tableLocation)) {
    return localFileLocation(join(tableLocation, configured));
  }
  if (/^file:/i.test(tableLocation)) {
    const literal = literalHadoopPath(tableLocation);
    const child = childLocation(tableLocation, configured);
    if (literal !== undefined) {
      return child;
    }
    const path = fileURLToPath(child);
    return encodedByte.test(fileURLToPath(tableLocation))
      ? pathToFileURL(path).href : localFileLocation(path);
  }
  if (hasLocationScheme(tableLocation)) {
    return childLocation(tableLocation, configured);
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    `Iceberg write locations require an absolute table location: ${tableLocation
      }`,
  );
}

export function dataLocation(
  table: TableMetadata,
  location: string,
): (filename: string, partition?: string) => string {
  const properties = table.properties ?? {};
  const tableRoot = (
    isAbsolute(location) ? localFileLocation(location) : location
  ).replace(/\/+$/, '');
  const configured = properties[DATA_PATH] ?? 'data';
  const objectStorage =
    properties['write.object-storage.enabled']?.toLowerCase() === 'true';
  const partitionedPaths =
    (
      properties['write.object-storage.partitioned-paths'] ?? 'true'
    ).toLowerCase() === 'true';
  const absolute = resolveWriteRoot(location, configured);
  if (!/^[a-z][a-z\d+.-]*:\//i.test(absolute)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid data location ${configured}`,
    );
  }
  const root = absolute.replace(/\/+$/, '');
  const local = /^file:/i.test(root);
  const localRoot = local
    ? (literalHadoopPath(root) ?? fileURLToPath(root + '/'))
    : undefined;
  let context = '';
  if (objectStorage && !absolute.startsWith(tableRoot)) {
    const tablePath = /^file:/i.test(tableRoot)
      ? (literalHadoopPath(tableRoot) ?? fileURLToPath(tableRoot + '/'))
      : tableRoot.replace(/^[a-z][a-z\d+.-]*:\/\/[^/]*/i, '');
    context = tablePath.split('/').filter(Boolean).slice(-2).join('/');
  }
  return (filename, partition) => {
    // A long identity value can exceed the local filesystem's filename limit.
    const fitsLocal =
      localRoot === undefined ||
      !partition?.split('/').some((component) => component.length > 255);
    const relative =
      partition && fitsLocal && (!objectStorage || partitionedPaths)
        ? `${partition}/${filename}`
        : filename;
    let path = relative;
    if (objectStorage) {
      const hash = (murmur3(Buffer.from(relative)) & 0xfffff)
        .toString(2)
        .padStart(20, '0');
      const prefix = `${hash.slice(0, 4)}/${hash.slice(4, 8)}/${hash.slice(8,
        12)}/${hash.slice(12)}`;
      path = context
        ? `${prefix}/${context}/${relative}`
        : `${prefix}${partitionedPaths ? '/' : '-'}${relative}`;
    }
    // Hadoop preserves escaped partition components literally when it opens a
    // file.
    if (
      localRoot !== undefined &&
      (path.includes('%') || literalHadoopPath(root) || root.includes('%'))
    ) {
      if (literalHadoopPath(root) !== undefined) {
        return childLocation(root, path);
      }
      const native = join(localRoot, path);
      return encodedByte.test(localRoot)
        ? pathToFileURL(native).href : localFileLocation(native);
    }
    return `${root}/${path}`;
  };
}

export function childLocation(directory: string, name: string): string {
  return directory.replace(/\/+$/, '') + '/' + name;
}
