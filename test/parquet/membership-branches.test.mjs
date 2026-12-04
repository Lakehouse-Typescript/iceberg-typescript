import assert from 'node:assert/strict';
import { test } from 'node:test';
import { plaintextParquetMembership } from
  '../../dist/parquet/read/pruning/membership.js';

test('skips blooms and dictionaries for protected columns', async () => {
  const membership = plaintextParquetMembership({}, 0);
  for (const column of [
    undefined,
    {},
    { meta_data: {}, file_path: 'encrypted' },
    { meta_data: {}, crypto_metadata: {} },
    { meta_data: {}, encrypted_column_metadata: {} },
  ]) {
    const group = { columns: [column] };
    assert.equal(await membership.bloom(group, 0, 0), undefined);
    assert.equal(await membership.dictionary(group, 0, 0), undefined);
  }
});
