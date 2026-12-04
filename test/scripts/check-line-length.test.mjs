import assert from 'node:assert/strict';
import { cp, mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { execFileSync, spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';

const root = fileURLToPath(new URL('../../', import.meta.url));

test('ignores generated review bundle files in line checks', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-line-check-'));
  try {
    execFileSync('git', ['init', '--quiet', directory]);
    await mkdir(join(directory, 'scripts'));
    await mkdir(join(directory, 'review-bundle'));
    const script = 'scripts/check-line-length.mjs';
    await cp(join(root, script), join(directory, script));
    await cp(join(root, '.oxlintrc.json'), join(directory, '.oxlintrc.json'));
    await symlink(
      join(root, 'node_modules'), join(directory, 'node_modules'), 'junction',
    );
    await cp(join(root, '.gitignore'), join(directory, '.gitignore'));
    const longLine = join(directory, 'review-bundle', 'long-line.txt');
    await writeFile(longLine, 'x'.repeat(120));
    const result = spawnSync(
      process.execPath,
      [join(directory, script)],
      { cwd: directory, encoding: 'utf8' },
    );
    assert.equal(result.status, 0, result.stderr || result.stdout);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
