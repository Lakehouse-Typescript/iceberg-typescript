import assert from 'node:assert/strict';
import { readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { dirname, isAbsolute, join, relative, sep } from 'node:path';

export async function finalizeSourceMaps(dist, root) {
  const generated = new Set(await readdir(dist, { recursive: true }));
  await Promise.all([...generated].filter((path) => path.endsWith('.js.map'))
    .map(async (path) => {
      const script = path.slice(0, -4);
      const code = generated.has(script)
        ? await readFile(join(dist, script), 'utf8') : '';
      if (!code.includes('sourceMappingURL=')) {
        await rm(join(dist, path));
        return;
      }
      const mapPath = join(dist, path);
      const map = JSON.parse(await readFile(mapPath, 'utf8'));
      const sources = map.sources.map((source) => {
        if (!isAbsolute(source)) {
          return source;
        }
        const local = relative(root, source);
        assert.ok(
          local !== '..' && !local.startsWith('..' + sep) && !isAbsolute(local),
          'Source map references a file outside the package',
        );
        return relative(dirname(mapPath), source).split(sep).join('/');
      });
      if (sources.some((source, index) => source !== map.sources[index])) {
        await writeFile(mapPath, JSON.stringify({ ...map, sources }));
      }
    }));
}
