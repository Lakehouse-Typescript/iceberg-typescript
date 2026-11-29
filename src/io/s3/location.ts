import { IcebergError } from '../../errors.js';

export interface S3Location {
  Bucket: string;
  Key: string;
}

export function isS3Location(location: string): boolean {
  return /^s3(?:a|n)?:\/\//i.test(location);
}

export function s3Location(location: string): S3Location {
  const parts =
    /^s3(?:a|n)?:\/\/([a-z0-9][a-z0-9._-]*)\/([^?#]+)(?:[?#].*)?$/is.exec(
      location,
    );
  const [, bucket, key] = parts ?? [];
  if (!bucket || !key) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid S3 object location');
  }
  // Iceberg stores the S3 key literally. Percent escapes in partition names are
  // part of the key.
  return { Bucket: bucket, Key: key };
}

export function s3Prefix(location: string, label: string): S3Location {
  const parts = /^s3(?:a|n)?:\/\/([a-z0-9][a-z0-9._-]*)(?:\/([^?#]*))?$/is.exec(
    location,
  );
  const [, bucket, path] = parts ?? [];
  if (!bucket) {
    throw new IcebergError('INVALID_ARGUMENT', `Invalid S3 ${label}`);
  }
  return { Bucket: bucket, Key: path ?? '' };
}

export function s3Directory(location: string): S3Location {
  const { Bucket: bucket, Key: key } = s3Prefix(location, 'listing directory');
  const prefix = key.replace(/\/+$/, '');
  return { Bucket: bucket, Key: prefix ? prefix + '/' : '' };
}

export function s3Endpoint(value: string | URL): URL {
  const url = new URL(value);
  if (
    (url.protocol !== 'http:' && url.protocol !== 'https:') ||
    url.username ||
    url.password ||
    url.search ||
    url.hash
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid S3 endpoint');
  }
  return url;
}
