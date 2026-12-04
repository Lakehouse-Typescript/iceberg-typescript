import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  isStorageLocationWithin,
  normalizeStorageLocation,
  storageLocationIdentity,
  storageLocationLookupKeys,
  storageLocationPrefixEntries,
  storageLocationsOverlap,
} from '../../dist/entrypoints/server.js';

async function tempRoot(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-storage-location-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

test('normalizes and caches local and remote storage locations', async (t) => {
  const root = await tempRoot(t);
  const localPath = join(root, 'path with spaces');
  const local = normalizeStorageLocation(localPath);
  assert.equal(local?.kind, 'local');
  assert.equal(local?.path, localPath);
  assert.equal(
    normalizeStorageLocation(new URL('file://' + localPath))?.path,
    localPath,
  );
  const legacy = normalizeStorageLocation('file:' + localPath + '%20name');
  assert.equal(legacy?.localFallbackPath, localPath + ' name');
  assert.equal(normalizeStorageLocation('file:/bad%ZZ')?.kind, 'local');
  assert.equal(normalizeStorageLocation('file://remote/path'), undefined);

  const location = 's3a://Bucket/root//table/';
  const remote = normalizeStorageLocation(location);
  assert.equal(remote?.kind, 'remote');
  assert.equal(remote?.storage, 's3:bucket');
  assert.deepEqual(storageLocationLookupKeys(location), [
    's3://bucket/root//table/',
    's3a://bucket/root//table/',
    's3n://bucket/root//table/',
  ]);
  if (remote?.indexOrigins) {
    remote.indexOrigins.push('mutated');
  }
  assert.equal(
    normalizeStorageLocation(location)?.indexOrigins?.includes('mutated'),
    false,
  );

  const invalid = 's3:/bucket/table';
  assert.equal(normalizeStorageLocation(invalid), undefined);
  assert.equal(normalizeStorageLocation(invalid), undefined);
  assert.equal(storageLocationIdentity(invalid), invalid);
  assert.deepEqual(storageLocationLookupKeys(invalid), [invalid]);
  assert.equal(storageLocationPrefixEntries(invalid), undefined);
});

test('compares local and remote roots without prefix or authority collisions',
  async (t) => {
    const root = await tempRoot(t);
    const localRoot = join(root, 'warehouse');
    const localChild = join(localRoot, 'table', 'data.parquet');
    assert.equal(isStorageLocationWithin(localRoot, localChild), true);
    assert.equal(isStorageLocationWithin(localRoot, localRoot + '-copy'),
      false);
    assert.equal(isStorageLocationWithin(localRoot, 's3://bucket/table'),
      false);

    assert.equal(
      isStorageLocationWithin('s3://bucket/warehouse',
        's3a://bucket/warehouse/table'),
      true,
    );
    assert.equal(
      isStorageLocationWithin('s3://bucket/warehouse',
        's3://bucket/warehouse-copy'),
      false,
    );
    assert.equal(
      isStorageLocationWithin('s3://bucket/warehouse',
        's3://other/warehouse/table'),
      false,
    );
    assert.equal(
      isStorageLocationWithin('s3://bucket/', 's3://bucket/table'),
      true,
    );
    assert.equal(storageLocationsOverlap(
      's3://bucket/a', 's3a://bucket/a/child',
    ), true);
    assert.equal(storageLocationsOverlap(
      's3://bucket/a', 's3://bucket/ab',
    ), false);
    assert.equal(storageLocationIdentity('s3://bucket/table/'),
      storageLocationIdentity('s3a://BUCKET/table'));
  assert.equal(storageLocationIdentity('s3://bucket/'),
    '["s3:bucket","/"]');

    const encodedParent = 's3://bucket/root/%252e%252e/secret';
    assert.equal(
      normalizeStorageLocation(encodedParent)?.hasEncodedParentSegment,
      true,
    );
    assert.equal(isStorageLocationWithin('s3://bucket/root', encodedParent),
      false);
    assert.equal(storageLocationsOverlap('s3://bucket/root', encodedParent),
      true);
  },
);

test('checks every decoding of Hadoop-style local data paths', async (t) => {
  const root = await tempRoot(t);
  const table = join(root, 'warehouse', 'ns', 'orders');
  const sibling = join(root, 'warehouse', 'ns', 'refunds');
  await mkdir(join(table, 'data'), { recursive: true });
  await mkdir(join(sibling, 'data'), { recursive: true });
  // A partition value of `../../escape` is one literal directory; decoded
  // it still resolves inside the table.
  const inside = `file:${table}/data/tenant=..%2F..%2Fescape/part.parquet`;
  assert.equal(normalizeStorageLocation(inside)?.hasEncodedParentSegment,
    true);
  assert.equal(isStorageLocationWithin(table, inside), true);
  assert.equal(storageLocationsOverlap(sibling, inside), false);
  assert.equal(storageLocationsOverlap(inside, table), true);
  // Decoded once or twice, these reach the sibling table.
  for (const escape of [
    `file:${table}/data/t=..%2F..%2F..%2F..%2Frefunds/data/p.parquet`,
    `file:${table}/data/t=..%252F..%252F..%252F..%252Frefunds/p.parquet`,
  ]) {
    assert.equal(isStorageLocationWithin(table, escape), false);
    assert.equal(storageLocationsOverlap(sibling, escape), true);
  }
  // A literal `..` is left to the filesystem and stays refused.
  assert.equal(isStorageLocationWithin(table,
    `file:${table}/data/x/../t=a%2F..%2Fb/part.parquet`), false);
});

test('creates local and remote prefix entries and lookup keys', async (t) => {
  const root = await tempRoot(t);
  const local = join(root, 'warehouse', 'table', 'metadata.json');
  const localPrefixes = storageLocationPrefixEntries(local);
  assert.ok(localPrefixes?.some(({ isRoot }) => isRoot));
  assert.ok(storageLocationPrefixEntries('/')?.some(({ isRoot }) => isRoot));
  assert.deepEqual(storageLocationLookupKeys(local), [
    new URL('file://' + local).href,
  ]);

  const remote = storageLocationPrefixEntries('gs://bucket/root/table');
  assert.ok(remote?.some(({ key, isRoot }) =>
    key === 'gs://bucket/root/table' && isRoot
  ));
  assert.ok(remote?.some(({ key }) => key === 'gcs://bucket/root'));
  assert.equal(
    storageLocationPrefixEntries('s3://bucket/%2e%2e/secret'),
    undefined,
  );
});

test('resolves local aliases and bounds canonical path caches', async (t) => {
  const root = await tempRoot(t);
  const target = join(root, 'target');
  const alias = join(root, 'alias');
  await mkdir(target);
  await symlink(target, alias, 'dir');
  assert.equal(storageLocationIdentity(target), storageLocationIdentity(alias));
  assert.equal(isStorageLocationWithin(target, join(alias, 'child')), true);

  const pathCache = { paths: new Map(), maximumEntries: 1 };
  storageLocationIdentity(join(root, 'first'), pathCache);
  storageLocationIdentity(join(root, 'second'), pathCache);
  assert.equal(pathCache.paths.size, 1);
  storageLocationIdentity(join(root, 'second'), pathCache);
  assert.equal(pathCache.paths.size, 1);

  const defaultCache = { paths: new Map() };
  storageLocationIdentity(join(root, 'cached'), defaultCache);
  assert.equal(defaultCache.paths.size, 1);

  for (let index = 0; index < 4_097; index += 1) {
    normalizeStorageLocation(`s3://cache-${index}/path`);
  }
});

test('returns false when local path canonicalization encounters symlink loops',
  async (t) => {
    const root = await tempRoot(t);
    const loop = join(root, 'loop');
    await symlink(loop, loop, 'file');
    assert.equal(isStorageLocationWithin(root, loop), false);
    assert.equal(storageLocationPrefixEntries(loop), undefined);

    const throwingCache = {
      paths: { get() { throw new Error('cache read failed'); } },
    };
    assert.equal(isStorageLocationWithin(root, join(root, 'child'),
      throwingCache), false);
    assert.equal(storageLocationPrefixEntries(root, throwingCache), undefined);
  },
);
