import assert from 'node:assert/strict';

export function webExportSources(exports) {
  const sources = new Map();
  for (const { types, ...conditions } of Object.values(exports)) {
    for (const target of new Set(Object.values(conditions))) {
      if (
        typeof target !== 'string' ||
        !/^\.\/dist\/(?:web|worker)\//.test(target)
      ) {
        continue;
      }
      assert.ok(
        typeof types === 'string' && /^\.\/dist\/.+\.d\.ts$/.test(types),
        `Missing declaration target for ${target}`,
      );
      const source = types.replace('./dist/', 'src/')
        .replace(/\.d\.ts$/, '.ts');
      assert.ok(
        !sources.has(target) || sources.get(target) === source,
        `Conflicting sources for ${target}`,
      );
      sources.set(target, source);
    }
  }
  return sources;
}
