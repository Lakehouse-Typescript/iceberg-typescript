import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

const { values } = parseArgs({ options: {
  build: { type: 'string', default: 'dist' },
  'compare-build': { type: 'string' },
  files: { type: 'string', default: '2048' },
  runs: { type: 'string', default: '5' },
  wide: { type: 'boolean', default: false },
} });
const files = Number(values.files);
const runs = Number(values.runs);
if (![files, runs].every((n) => Number.isSafeInteger(n) && n > 0)) {
  throw new RangeError('Use positive integers for --files and --runs');
}

async function load(build) {
  const path = resolve(build, 'entrypoints/table.js');
  const { LocalTable } = await import(pathToFileURL(path));
  return { build, LocalTable, times: [] };
}

const builds = [await load(values.build)];
if (values['compare-build']) {
  builds.push(await load(values['compare-build']));
}
const root = await mkdtemp(join(tmpdir(), 'iceberg-equality-planning-'));
try {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'long', required: true }],
  };
  const empty = await builds[0].LocalTable.create(root, schema, {
    formatVersion: 2,
  });
  const rows = Array.from({ length: files * 2 }, (_, i) => ({ id: BigInt(i) }));
  const data = await empty.append(rows, { format: 'avro', maxRowsPerFile: 2 });
  const keys = rows.filter((_, i) => i % 2 === 0);
  const deleted = await data.deleteEqual(['id'], keys, {
    format: 'avro', maxRowsPerFile: 1,
  });
  if (values.wide) {
    await deleted.deleteEqual(['id'], [rows[0], rows.at(-1)], {
      format: 'avro',
    });
  }

  for (let run = 0; run <= runs; run++) {
    for (const { build, LocalTable, times } of builds) {
      const table = await LocalTable.open(root);
      globalThis.gc?.();
      const start = performance.now();
      const tasks = await table.planFiles();
      const ms = performance.now() - start;
      assert.equal(tasks.length, files);
      for (const { file, deletes } of tasks) {
        assert.equal(deletes.length, values.wide ? 2 : 1);
        const point = deletes.find(({ file }) => file.recordCount === 1n);
        assert.deepEqual(
          point.file.lowerBounds.get(1), file.lowerBounds.get(1),
        );
        if (values.wide) {
          assert.ok(deletes.some(({ file }) => file.recordCount === 2n));
        }
      }
      if (run) {
        times.push(ms);
        console.log({ build, files, run, ms });
      }
    }
    builds.reverse();
  }
  for (const { build, times } of builds) {
    const sorted = times.toSorted((a, b) => a - b);
    const medianMs = (sorted[Math.floor(runs / 2)] +
      sorted[Math.floor((runs - 1) / 2)]) / 2;
    console.log({ build, files, wide: values.wide, runs, medianMs });
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
