import assert from 'node:assert/strict';
import { test } from 'node:test';
import { FileContent } from '../../dist/manifests/wire.js';
import { taskWithDeletes } from
  '../../dist/scan/planning/manifest-read-plan.js';

function planned(path, format, content) {
  return {
    file: {
      path, format, content, partition: {}, recordCount: 1n, fileSize: 1n,
    },
    specId: 0,
    snapshotId: 1n,
    dataSequenceNumber: 1n,
    fileSequenceNumber: 1n,
  };
}

test('a deletion vector replaces position deletes and retains equality deletes', () => {
  const data = planned('data.parquet', 'PARQUET', FileContent.Data);
  const position = planned(
    'position.parquet', 'PARQUET', FileContent.PositionDeletes,
  );
  const vector = planned(
    'vector.puffin', 'PUFFIN', FileContent.PositionDeletes,
  );
  const equality = planned(
    'equality.parquet', 'PARQUET', FileContent.EqualityDeletes,
  );
  const select = (...deletes) => taskWithDeletes({ ...data }, {
    forData: () => deletes,
  }).deletes;
  assert.deepEqual(select(position, equality), [position, equality]);
  assert.deepEqual(select(position, vector, equality), [vector, equality]);
  assert.throws(
    () => select(vector, {
      ...vector, file: { ...vector.file, path: 'other' },
    }),
    { icebergCode: 'INVALID_METADATA', message: /Multiple deletion vectors/ },
  );
});
