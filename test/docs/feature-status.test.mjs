import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

test('README describes v1–v3 support and opt-in use of the pinned v4 draft', async () => {
  const readme = await readFile(
    new URL('../../README.md', import.meta.url),
    'utf8',
  );
  const introduction = readme.split(/^## /m, 1)[0].replace(/\s+/g, ' ');

  assert.match(introduction, /\bv1–v3\b/);
  assert.match(introduction, /opt[\s-]in.*pinned v4 draft/i);
});

test('feature status marks v4 as an opt-in draft', async () => {
  const featureStatus = await readFile(
    new URL('../../docs/feature-status.md', import.meta.url),
    'utf8',
  );

  assert.ok(
    featureStatus.includes(
      '| [Draft v4](#draft-v4) | Opt-in support for the pinned draft. |',
    ),
  );
});
