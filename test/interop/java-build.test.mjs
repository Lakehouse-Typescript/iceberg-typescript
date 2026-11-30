import assert from 'node:assert/strict';
import { readFile, rm } from 'node:fs/promises';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import { createJavaInteropBuild } from '../../interop/java-build.mjs';

const interopRoot = fileURLToPath(new URL('../../interop/', import.meta.url));

test('creates independent Java interop Maven build roots', async (t) => {
  const builds = await Promise.all([
    createJavaInteropBuild(interopRoot),
    createJavaInteropBuild(interopRoot),
  ]);
  t.after(async () => {
    await Promise.all(builds.map(({ directory }) =>
      rm(directory, { force: true, recursive: true }),
    ));
  });

  assert.notEqual(builds[0]?.classesDirectory, builds[1]?.classesDirectory);
  assert.notEqual(builds[0]?.classpathFile, builds[1]?.classpathFile);
  for (const build of builds) {
    assert.equal(
      await readFile(build.pomFile, 'utf8'),
      await readFile(join(interopRoot, 'pom.xml'), 'utf8'),
    );
    assert.equal(
      await readFile(
        join(build.directory, 'src', 'main', 'java', 'Interop.java'), 'utf8',
      ),
      await readFile(
        join(interopRoot, 'src', 'main', 'java', 'Interop.java'), 'utf8',
      ),
    );
  }
});
