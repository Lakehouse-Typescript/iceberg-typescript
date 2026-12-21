import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { createS3FileIO } from '../dist/entrypoints/s3.js';
import { checkS3FileIO } from './s3-file-io-scenarios.mjs';

const location = process.env.ICEBERG_S3_TEST_LOCATION;
const region = process.env.ICEBERG_S3_TEST_REGION;

test('verifies signed S3 object and multipart operations', {
  skip: !location && !region,
}, async (t) => {
  const match = location?.match(/^s3:\/\/[a-z0-9][a-z0-9._-]*\/([^?#\\]+)$/u);
  const path = match?.[1].replace(/\/+$/u, '');
  if (
    !region || !path ||
    [...location].some((character) => character.charCodeAt(0) < 32) ||
    path.split('/').some((part) => !part || part === '.' || part === '..')
  ) {
    throw new Error('Set a region and a nonempty sandbox s3:// prefix');
  }
  const prefix =
    location.replace(/\/+$/u, '') + '/iceberg-interop-' + randomUUID();
  const io = createS3FileIO({ region });
  const multipart = createS3FileIO({
    region,
    multipart: { partSizeBytes: 5 * 1024 ** 2 },
  });
  t.after(() => {
    io.destroy();
    multipart.destroy();
  });
  await checkS3FileIO(io, multipart, prefix);
});
