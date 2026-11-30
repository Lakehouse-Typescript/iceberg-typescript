import { cp, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

export async function createJavaInteropBuild(root) {
  const directory = await mkdtemp(
    join(tmpdir(), 'iceberg-java-interop-'),
  );
  try {
    await cp(join(root, 'pom.xml'), join(directory, 'pom.xml'));
    await cp(join(root, 'src'), join(directory, 'src'), { recursive: true });
    return {
      directory,
      pomFile: join(directory, 'pom.xml'),
      classesDirectory: join(directory, 'target', 'classes'),
      classpathFile: join(directory, 'target', 'classpath.txt'),
    };
  } catch (error) {
    await rm(directory, { force: true, recursive: true });
    throw error;
  }
}
