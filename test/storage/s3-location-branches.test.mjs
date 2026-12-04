import assert from 'node:assert/strict';
import test from 'node:test';
import {
  isS3Location,
  s3Directory,
  s3Endpoint,
  s3Location,
  s3Prefix,
} from '../../dist/io/s3/location.js';

test('S3 location helpers preserve keys and validate directories and endpoints', () => {
  assert.equal(isS3Location('S3A://records-bucket/events'), true);
  assert.equal(isS3Location('https://storage.example/events'), false);
  assert.deepEqual(
    s3Location('s3a://Records-Bucket/events/key%2Fpart?version=1'),
    { Bucket: 'Records-Bucket', Key: 'events/key%2Fpart' },
  );
  for (const location of [
    'https://storage.example/events',
    's3://records-bucket',
    's3://records-bucket/',
  ]) {
    assert.throws(() => s3Location(location), /Invalid S3 object location/);
  }
  assert.deepEqual(s3Prefix('s3://records-bucket', 'listing directory'), {
    Bucket: 'records-bucket',
    Key: '',
  });
  assert.throws(
    () => s3Prefix('https://storage.example/events', 'listing directory'),
    /Invalid S3 listing directory/,
  );
  assert.deepEqual(s3Directory('s3n://records-bucket/events///'), {
    Bucket: 'records-bucket',
    Key: 'events/',
  });
  assert.deepEqual(s3Directory('s3://records-bucket'), {
    Bucket: 'records-bucket',
    Key: '',
  });
  assert.equal(s3Endpoint('https://storage.example/path').host,
    'storage.example');
  for (const endpoint of [
    'ftp://storage.example',
    'https://user@storage.example',
    'https://:secret@storage.example',
    'https://storage.example?version=1',
    'https://storage.example/#section',
  ]) {
    assert.throws(() => s3Endpoint(endpoint), /Invalid S3 endpoint/);
  }
});
