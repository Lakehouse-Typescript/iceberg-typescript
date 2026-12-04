import assert from 'node:assert/strict';
import test from 'node:test';
import {
  gcsDirectory,
  gcsLocation,
  isGcsLocation,
} from '../../dist/io/gcs/location.js';

test('GCS location helpers validate object and directory edge cases', () => {
  assert.equal(isGcsLocation('gs://warehouse/events/data.parquet'), true);
  assert.equal(isGcsLocation('https://storage.example/data.parquet'), false);
  assert.deepEqual(
    gcsLocation('gs://warehouse/events/key%2Fvalue?generation=1'),
    { bucket: 'warehouse', name: 'events/key%2Fvalue' },
  );
  for (const location of [
    'https://storage.example/data.parquet',
    'gs://warehouse',
    'gs://warehouse/.',
    'gs://warehouse/..',
  ]) {
    assert.throws(() => gcsLocation(location), /Invalid GCS object location/);
  }
  assert.deepEqual(gcsDirectory('gs://warehouse/events///'), {
    bucket: 'warehouse',
    name: 'events/',
  });
  assert.deepEqual(gcsDirectory('gs://warehouse'), {
    bucket: 'warehouse',
    name: '',
  });
  assert.throws(
    () => gcsDirectory('https://storage.example/events'),
    /Invalid GCS listing directory/,
  );
});
