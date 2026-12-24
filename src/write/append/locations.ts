import { IcebergError } from '../../errors.js';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { isAbsolute } from 'node:path';
import type { FileIO } from '../../io/files/file-io.js';
import { localPathResolvers } from '../../io/files/file-io.js';
import {
  literalLocalFilePath, localFileLocation,
} from '../../metadata/location.js';

interface DataFileLocation {
  path: string;
  key: string;
}

export function dataFileLocation(path: string): DataFileLocation {
  if (typeof path !== 'string' || !path || path.includes('\0')) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid data file location');
  }
  const literal = literalLocalFilePath(path);
  if (literal !== undefined) {
    return { path, key: pathToFileURL(literal).href };
  }
  if (isAbsolute(path)) {
    return { path: localFileLocation(path), key: pathToFileURL(path).href };
  }
  if (/^file:/i.test(path)) {
    const local = fileURLToPath(path);
    return { path: localFileLocation(local), key: pathToFileURL(local).href };
  }
  if (!/^[a-z][a-z0-9+.-]*:/i.test(path)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Data file location must be absolute: ${path}`,
    );
  }
  return { path, key: path };
}

export async function resolveFileLocation(
  io: FileIO,
  location: DataFileLocation,
): Promise<DataFileLocation> {
  const resolvePath = location.key.startsWith('file:') &&
    location.path.includes('%') && localPathResolvers.get(io);
  if (!resolvePath) {
    return location;
  }
  const path = await resolvePath(location.path);
  const key = pathToFileURL(path).href;
  return key === location.key
    ? location : { path: localFileLocation(path), key };
}

export async function resolveExternalFileLocation(
  io: FileIO,
  path: string,
): Promise<string> {
  return (await resolveFileLocation(io, dataFileLocation(path))).path;
}
