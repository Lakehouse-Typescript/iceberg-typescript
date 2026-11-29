import { IcebergError } from '../../errors.js';

export interface GcsLocation {
  bucket: string;
  name: string;
}

export function isGcsLocation(location: string): boolean {
  return location.startsWith('gs://');
}

export function gcsLocation(location: string): GcsLocation {
  const parts = /^gs:\/\/([a-z0-9][a-z0-9._-]*)\/([^?#\r\n]+)(?:[?#].*)?$/.exec(
    location,
  );
  const [, bucket, name] = parts ?? [];
  if (!bucket || !name || name === '.' || name === '..') {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid GCS object location');
  }
  // Iceberg preserves the object name literally, including escapes used in
  // partition paths.
  return { bucket, name };
}

export function gcsDirectory(location: string): GcsLocation {
  const parts = /^gs:\/\/([a-z0-9][a-z0-9._-]*)(?:\/([^?#\r\n]*))?$/.exec(
    location,
  );
  const [, bucket, path] = parts ?? [];
  if (!bucket) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid GCS listing directory');
  }
  const prefix = path?.replace(/\/+$/, '');
  return { bucket, name: prefix ? prefix + '/' : '' };
}
