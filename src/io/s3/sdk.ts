import { IcebergError, missingDependency } from '../../errors.js';
import { createRequire } from 'node:module';
import { isRecord } from '../../metadata/index.js';

const require = createRequire(import.meta.url);

const s3Constructors = {
  AbortMultipartUploadCommand: true,
  CompleteMultipartUploadCommand: true,
  CreateMultipartUploadCommand: true,
  DeleteObjectCommand: true,
  DeleteObjectsCommand: true,
  GetObjectCommand: true,
  HeadObjectCommand: true,
  ListObjectsV2Command: true,
  PutObjectCommand: true,
  S3Client: true,
  UploadPartCommand: true,
};

type S3Sdk = Pick<
  typeof import('@aws-sdk/client-s3'),
  keyof typeof s3Constructors
>;
type HttpProtocol = Pick<typeof import('@smithy/protocol-http'), 'HttpRequest'>;

let loaded: S3Sdk | undefined;

function requireDependency(name: string): unknown {
  let path: string;
  try {
    path = require.resolve(name);
  } catch (error) {
    throw missingDependency(error, name);
  }
  return require(path);
}

function isS3Sdk(value: unknown): value is S3Sdk {
  return (
    isRecord(value) &&
    Object.keys(s3Constructors).every(
      (name) => typeof value[name] === 'function',
    )
  );
}

/** Defer the SDK while keeping the public S3 factory synchronous. */
export function loadS3Sdk(): S3Sdk {
  if (loaded) {
    return loaded;
  }
  const sdk = requireDependency('@aws-sdk/client-s3');
  if (!isS3Sdk(sdk)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'The AWS SDK is missing required S3 constructors',
    );
  }
  return (loaded = sdk);
}

function isHttpProtocol(value: unknown): value is HttpProtocol {
  const request = isRecord(value) ? value.HttpRequest : undefined;
  return (
    typeof request === 'function' &&
    'clone' in request &&
    typeof request.clone === 'function'
  );
}

export function loadS3HttpRequest(): HttpProtocol['HttpRequest'] {
  const protocol = requireDependency('@smithy/protocol-http');
  if (!isHttpProtocol(protocol)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'The Smithy HTTP protocol is missing HttpRequest.clone',
    );
  }
  return protocol.HttpRequest;
}
