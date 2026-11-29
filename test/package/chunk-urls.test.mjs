import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { mergeNodeChunks } from '../../scripts/merge-node-chunks.mjs';

test('merged chunks retain the URL of each source module', async (t) => {
  const dist = await mkdtemp(join(tmpdir(), 'iceberg-chunk-urls-'));
  t.after(() => rm(dist, { recursive: true, force: true }));
  await writeFile(join(dist, 'package.json'), '{"type":"module"}');
  const entries = ['first', 'second']
    .map((name) => join(dist, name, 'probe.js'));
  for (const entry of entries) {
    await mkdir(dirname(entry));
    await writeFile(entry, 'export const location = () => import.meta.url;\n');
  }

  await mergeNodeChunks(
    dist, entries, 'node-chunks', { minify: true }, new Set(),
  );

  for (const entry of entries) {
    const url = pathToFileURL(entry);
    const { location } = await import(url);
    assert.equal(location(), url.href);
  }
});
