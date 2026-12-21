import { IcebergError } from '../../errors.js';
import { literalHadoopPath } from '../../io/locations/data-location.js';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { isAbsolute } from 'node:path';
import type { FileIO } from '../../io/files/file-io.js';
import { localPathResolvers } from '../../io/files/file-io.js';
import { localFileLocation } from '../../metadata/location.js';

interface DataFileLocation {
  path: string;
  key: string;
  decodedKey?: string;
}

export function dataFileLocation(path: string): DataFileLocation {
  if (typeof path !== 'string' || !path || path.includes('\0')) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid data file location');
  }
  const literal = literalHadoopPath(path);
  if (literal !== undefined) {
    const location: DataFileLocation = {
      path,
      key: pathToFileURL(literal).href,
    };
    if (literal.includes('%')) {
      try {
        const decoded = pathToFileURL(fileURLToPath(path)).href;
        if (decoded !== location.key) {
          location.decodedKey = decoded;
        }
      } catch {
        // Hadoop paths can contain escapes that are invalid in file URLs.
      }
    }
    return location;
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
  const resolvePath = location.decodedKey && localPathResolvers.get(io);
  if (!resolvePath) {
    return location;
  }
  const key = pathToFileURL(await resolvePath(location.path)).href;
  return key === location.key ? location : { path: key, key };
}

export async function resolveExternalFileLocation(
  io: FileIO,
  path: string,
): Promise<string> {
  return (await resolveFileLocation(io, dataFileLocation(path))).path;
}
