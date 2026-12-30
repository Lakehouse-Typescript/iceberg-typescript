import assert from 'node:assert/strict';
import { cp, mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { execFileSync, spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';

const root = fileURLToPath(new URL('../../', import.meta.url));
const nodeExecutable = typeof Deno === 'undefined'
  ? process.execPath
  : process.env.NODE_BINARY ?? 'node';
const nodeAvailable = spawnSync(nodeExecutable, ['--version']).status === 0;

test(
  'warns on long source lines and skips generated review bundles',
  { skip: !nodeAvailable },
  async () => {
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
    await writeFile(join(directory, 'example.ts'), 'x'.repeat(81));
    const result = spawnSync(
      nodeExecutable,
      [join(directory, script)],
      { cwd: directory, encoding: 'utf8' },
    );
    assert.equal(result.status, 0, result.stderr || result.stdout);
    assert.match(result.stderr, /example\.ts:1: warning: 81 chars/u);
    assert.doesNotMatch(result.stderr, /review-bundle/u);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
  },
);
