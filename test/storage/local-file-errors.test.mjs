import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { getIcebergErrorCode } from '../../dist/errors.js';
import { localFileIO } from '../../dist/io/local/file-io.js';

test('local read errors keep the Iceberg and native filesystem codes', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-file-errors-'));
  t.after(() => rm(directory, { recursive: true, force: true }));

  await assert.rejects(localFileIO.read(join(directory, 'missing.avro')), (
    error,
  ) => {
    assert.equal(getIcebergErrorCode(error), 'FILE_NOT_FOUND');
    assert.equal(error.code, 'ENOENT');
    assert.equal(error.cause.code, 'ENOENT');
    return true;
  });
});
