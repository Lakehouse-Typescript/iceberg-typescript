import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';

const root = fileURLToPath(new URL('../../', import.meta.url));

test('ignores generated review bundle files in line checks', async () => {
  const bundle = join(root, 'review-bundle');
  await mkdir(bundle, { recursive: true });
  const directory = await mkdtemp(join(bundle, '.line-check-'));
  try {
    await writeFile(join(directory, 'long-line.txt'), 'x'.repeat(120));
    const result = spawnSync(
      process.execPath,
      [join(root, 'scripts/check-line-length.mjs')],
      { cwd: root, encoding: 'utf8' },
    );
    assert.equal(result.status, 0, result.stderr || result.stdout);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
