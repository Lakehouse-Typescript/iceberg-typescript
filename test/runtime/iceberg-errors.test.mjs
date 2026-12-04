import assert from 'node:assert/strict';
import { test } from 'node:test';
import { AzureFileIOError } from '../../dist/entrypoints/azure.js';
import {
  IcebergError,
  RestCatalogError,
  RestCommitUnknownError,
  getIcebergErrorCode,
  parseMetadata,
} from '../../dist/index.js';
import { TablePurgeError } from '../../dist/entrypoints/sql.js';
import {
  parseFunctionMetadata,
  parseViewMetadata,
} from '../../dist/entrypoints/catalog-metadata.js';

test('reads the outer code and preserves provider fields and causes', () => {
  const rejection = new RestCatalogError(409, 'CommitFailedException', 'stale');
  const unknown = new RestCommitUnknownError('Commit response lost', rejection);
  assert.ok(unknown instanceof IcebergError);
  assert.equal(getIcebergErrorCode(unknown), 'COMMIT_STATE_UNKNOWN');
  assert.equal(getIcebergErrorCode(rejection), 'COMMIT_CONFLICT');
  assert.equal(unknown.cause, rejection);
  assert.equal(rejection.status, 409);
  assert.equal(rejection.type, 'CommitFailedException');

  const exists = new AzureFileIOError(409, 'BlobAlreadyExists', 'PUT');
  assert.equal(getIcebergErrorCode(exists), 'FILE_ALREADY_EXISTS');
  assert.equal(exists.code, 'BlobAlreadyExists');
  assert.equal(exists.status, 409);

  const failure = new Error('File service rejected deletion');
  const purge = new TablePurgeError(
    'metadata.json',
    ['file.parquet'],
    [failure],
  );
  assert.ok(purge instanceof AggregateError);
  assert.equal(getIcebergErrorCode(purge), 'PURGE_INCOMPLETE');
  assert.equal(purge.errors[0], failure);
  assert.deepEqual(purge.pendingFiles, ['file.parquet']);
});

test('recognizes codes from other copies and accepts other values', () => {
  assert.equal(getIcebergErrorCode(null), undefined);
  assert.equal(getIcebergErrorCode(undefined), undefined);
  assert.equal(getIcebergErrorCode('INVALID_ARGUMENT'), undefined);
  const foreign = { icebergCode: 'INVALID_ARGUMENT' };
  assert.equal(getIcebergErrorCode(foreign), 'INVALID_ARGUMENT');
  assert.equal(getIcebergErrorCode({ icebergCode: 'EACCES' }), undefined);
  assert.equal(getIcebergErrorCode({ cause: foreign }), undefined);
  const abort = new DOMException('Stopped', 'AbortError');
  assert.equal(getIcebergErrorCode(abort), undefined);
  const opaque = new Proxy({}, {
    getOwnPropertyDescriptor() {
      throw new Error('Opaque error');
    },
  });
  assert.equal(getIcebergErrorCode(opaque), undefined);
});

test('distinguishes invalid metadata from unsupported format versions', () => {
  const parsers = [parseViewMetadata, parseFunctionMetadata];
  for (const parse of parsers) {
    assert.throws(() => parse('{'), (error) =>
      error instanceof IcebergError &&
      error.message === 'Malformed table metadata' &&
      getIcebergErrorCode(error) === 'INVALID_METADATA');
    assert.throws(() => parse('[]'), (error) =>
      getIcebergErrorCode(error) === 'INVALID_METADATA');
    assert.throws(() => parse('{}'), (error) =>
      getIcebergErrorCode(error) === 'INVALID_METADATA');
    assert.throws(() => parse('{"format-version":999}'), (error) =>
      getIcebergErrorCode(error) === 'UNSUPPORTED_FEATURE');
  }
  const secret = 'SENSITIVE-METADATA-MARKER';
  assert.throws(() => parseMetadata(secret + ' { invalid JSON'), (error) =>
    error instanceof IcebergError &&
    getIcebergErrorCode(error) === 'INVALID_METADATA' &&
    error.message === 'Malformed table metadata' &&
    error.cause instanceof SyntaxError &&
    !error.message.includes(secret));
  assert.throws(() => parseMetadata('[]'),
    { icebergCode: 'INVALID_METADATA' });
  assert.throws(() => parseMetadata('{}'),
    { icebergCode: 'INVALID_METADATA' });
  assert.throws(() => parseMetadata('{"format-version":999}'),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
});
