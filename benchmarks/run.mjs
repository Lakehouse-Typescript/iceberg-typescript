import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rename,
  rm,
  writeFile,
} from 'node:fs/promises';
import { availableParallelism, cpus } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { parseArgs, promisify } from 'node:util';

const { values } = parseArgs({
  options: {
    fixtures: { type: 'string' },
    output: { type: 'string' },
    'go-binary': { type: 'string' },
    'ts-entry': { type: 'string' },
    cases: { type: 'string' },
    'cold-scans': { type: 'boolean' },
    durability: { type: 'string', default: 'sync' },
    blocks: { type: 'string', default: '5' },
    samples: { type: 'string' },
    warmups: { type: 'string' },
  },
});
const { fixtures, output, durability } = values;
const coldScans = values['cold-scans'] === true;
assert(
  durability === 'sync' || durability === 'buffered',
  '--durability must be sync or buffered',
);
assert(fixtures && output, '--fixtures and --output are required');
function number(value, min, name) {
  const parsed = Number(value);
  assert(
    Number.isSafeInteger(parsed) && parsed >= min,
    `--${name} must be an integer of at least ${min}`,
  );
  return parsed;
}
const blocks = number(values.blocks, 1, 'blocks');
const samples = number(values.samples ?? (coldScans ? '1' : '7'), 1, 'samples');
const warmups = number(values.warmups ?? (coldScans ? '0' : '3'), 0, 'warmups');
assert(
  !coldScans || (samples === 1 && warmups === 0),
  '--cold-scans requires one sample per process and zero warmups',
);
const fixturesPath = resolve(fixtures);
await mkdir(fixturesPath, { recursive: true });
const outputPath = resolve(output);
await mkdir(dirname(outputPath), { recursive: true });
const run = promisify(execFile);
const nodeFlags = process.execArgv.filter((flag) =>
  /^--no[-_]addons$/u.test(flag),
);
const tsEntry = pathToFileURL(
  resolve(values['ts-entry'] ?? join(import.meta.dirname, '../dist/index.js')),
).href;
const tsRoot = dirname(dirname(fileURLToPath(tsEntry)));
const casesFile = join(fixturesPath, 'cases.json');
const goVersion = 'v0.8.0';
const tolerance = 1.05;
const gobinary = values['go-binary']
  ? resolve(values['go-binary'])
  : join(fixturesPath, 'iceberg-go');
if (!values['go-binary']) {
  const goDir = join(import.meta.dirname, 'go');
  await run('go', ['build', '-mod=readonly', '-o', gobinary, '.'], {
    cwd: goDir,
    maxBuffer: 8 << 20,
  });
}
const goBuild = (await run('go', ['version', '-m', gobinary])).stdout;
assert(
  goBuild.includes(`github.com/apache/iceberg-go\t${goVersion}\t`) &&
    !goBuild.split('\n').some((line) => line.includes('=>')),
  'Go binary must use the pinned module without replacements',
);
let cases;
try {
  cases = JSON.parse(await readFile(casesFile, 'utf8'));
} catch (error) {
  if (error.code !== 'ENOENT') {
    throw error;
  }
  await run(
    process.execPath,
    [...nodeFlags, join(import.meta.dirname, 'fixtures.mjs'), fixturesPath],
    { maxBuffer: 8 << 20 },
  );
  cases = JSON.parse(await readFile(casesFile, 'utf8'));
}
assert.equal(cases.length, 50);
assert.equal(new Set(cases.map((job) => job.id)).size, 50);
if (values.cases) {
  const ids = values.cases.split(',');
  cases = cases.filter((job) => ids.includes(job.id));
  assert.deepEqual(
    cases.map((job) => job.id).sort(),
    [...new Set(ids)].sort(),
    'Unknown workload',
  );
}
if (coldScans) {
  if (values.cases) {
    assert(
      cases.every(({ type }) => type === 'scan'),
      '--cold-scans only accepts scan workloads',
    );
  }
  cases = cases.filter(({ type }) => type === 'scan').map((job) => ({
    ...job,
    warmHandle: true,
    repetitions: 1,
  }));
}

async function packageFingerprint(root) {
  const dist = join(root, 'dist');
  const files = (await readdir(dist, { recursive: true }))
    .filter((name) => name.endsWith('.js'))
    .sort();
  const digest = createHash('sha256');
  for (const file of files) {
    digest
      .update(file + '\0')
      .update(await readFile(join(dist, file)))
      .update('\0');
  }
  return { compiledJavaScriptSha256: digest.digest('hex') };
}

const report = {
  configuration: {
    blocks,
    samples,
    warmups,
    coldScans,
    tolerance,
    durability,
    node: process.version,
    goBuild,
    platform: process.platform,
    architecture: process.arch,
    cpu: cpus()[0]?.model,
    logicalCpusAvailable: availableParallelism(),
    goMaxProcs: process.env.GOMAXPROCS ?? '4',
    typescript: await packageFingerprint(tsRoot),
  },
  comparisons: [],
  blocks: [],
};

function shuffle(entries, seed) {
  const shuffled = entries.slice();
  for (let i = shuffled.length - 1; i > 0; i--) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    const swap = seed % (i + 1);
    [shuffled[i], shuffled[swap]] = [shuffled[swap], shuffled[i]];
  }
  return shuffled;
}

function median(values) {
  const sorted = values.toSorted((a, b) => a - b);
  const middle = sorted.length >> 1;
  return sorted.length % 2
    ? sorted[middle]
    : (sorted[middle - 1] + sorted[middle]) / 2;
}
function percentile95(values) {
  return values.toSorted((a, b) => a - b)[Math.ceil(values.length * 0.95) - 1];
}

function firstBatchMedian(rows) {
  const times = rows.map(({ firstBatchMs }) => firstBatchMs);
  return times.every(Number.isFinite) ? median(times) : undefined;
}

function summarize() {
  return cases.map((job) => {
    const pairs = report.blocks.map(({ go, ts }) => [go[job.id], ts[job.id]]);
    const errors = [
      ...new Set(
        pairs.flatMap(([go, ts]) => [
          ...(go?.error ? [`Go: ${go.error}`] : []),
          ...(ts?.error ? [`TypeScript: ${ts.error}`] : []),
        ]),
      ),
    ];
    const details = { id: job.id, group: job.group, expected: job.expected };
    if (errors.length) {
      return { ...details, status: 'invalid', errors };
    }
    const go = pairs.map(([row]) => median(row.times));
    const ts = pairs.map(([, row]) => median(row.times));
    const goMedianMs = median(go);
    const tsMedianMs = median(ts);
    const tsOverGo = tsMedianMs / goMedianMs;
    return {
      ...details,
      status: tsOverGo <= tolerance ? 'parity' : 'slower',
      goMedianMs,
      tsMedianMs,
      tsOverGo,
      goP95Ms: percentile95(pairs.flatMap(([row]) => row.times)),
      tsP95Ms: percentile95(pairs.flatMap(([, row]) => row.times)),
      blockRatios: ts.map((duration, i) => duration / go[i]),
      ...(coldScans && {
        goFirstBatchMedianMs: firstBatchMedian(pairs.map(([row]) => row)),
        tsFirstBatchMedianMs: firstBatchMedian(pairs.map(([, row]) => row)),
        goProcessMedianMs: median(pairs.map(([row]) => row.processMs)),
        tsProcessMedianMs: median(pairs.map(([, row]) => row.processMs)),
      }),
    };
  });
}

async function measure(client, selected, file, temp) {
  const interpreter = client === 'ts' ? process.execPath : gobinary;
  const args =
    client === 'ts'
      ? [...nodeFlags, join(import.meta.dirname, 'typescript.mjs')]
      : [];
  args.push(file, String(samples), String(warmups), temp);
  const start = performance.now();
  const child = run(interpreter, args, {
    env: {
      ...process.env,
      GOMAXPROCS: report.configuration.goMaxProcs,
      ICEBERG_BENCH_TS_ENTRY: tsEntry,
      ICEBERG_BENCH_DURABILITY: durability,
      ICEBERG_BENCH_COLD_SCAN: coldScans ? '1' : '0',
    },
    maxBuffer: 16 << 20,
    timeout: 300_000,
  });
  let processMs;
  if (coldScans) {
    child.child.stdout.once('data', () => {
      processMs = performance.now() - start;
    });
  }
  const { stdout } = await child;
  const rows = stdout
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line));
  if (coldScans && rows[0]?.scanFinished === true) {
    const marker = rows.shift();
    assert.equal(marker.id, selected[0].id);
    assert(Number.isFinite(processMs) && processMs > 0);
    rows[0].processMs = processMs;
    if (marker.firstBatchMs !== undefined) {
      assert(
        Number.isFinite(marker.firstBatchMs) && marker.firstBatchMs > 0 &&
          marker.firstBatchMs <= rows[0].times[0],
        `${marker.id} returned an invalid first-batch time`,
      );
      rows[0].firstBatchMs = marker.firstBatchMs;
    }
  }
  assert.deepEqual(
    rows.map((row) => row.id),
    selected.map((job) => job.id),
    `${client} returned the wrong workloads`,
  );
  for (const [index, row] of rows.entries()) {
    if (row.error) {
      continue;
    }
    assert(
      !coldScans || row.processMs !== undefined,
      'Missing cold scan marker',
    );
    assert.deepEqual(row.result, selected[index].expected, row.id);
    assert.equal(row.times.length, samples);
    assert(
      row.times.every((t) => Number.isFinite(t) && t > 0),
      `${row.id} returned an invalid sample`,
    );
  }
  return Object.fromEntries(rows.map((row) => [row.id, row]));
}

const temp = await mkdtemp(join(fixturesPath, 'run-'));
try {
  const blockCases = join(temp, 'cases.json');
  for (let block = 0; block < blocks; block++) {
    const selected = shuffle(cases, 0x189701 + block);
    const order = block % 2 === 0 ? ['go', 'ts'] : ['ts', 'go'];
    const measured = { order };
    const label = `Block ${block + 1}/${blocks}`;
    if (coldScans) {
      console.error(`${label} · ${selected.length} cold scans`);
    }
    const groups = coldScans ? selected.map((job) => [job]) : [selected];
    for (const group of groups) {
      await writeFile(blockCases, JSON.stringify(group));
      for (const client of order) {
        if (!coldScans) {
          const engine = client === 'go' ? 'Go' : 'TypeScript';
          console.error(`${label} · ${engine} · ${group.length} workloads`);
        }
        const results = await measure(client, group, blockCases, temp);
        Object.assign(measured[client] ??= {}, results);
      }
    }
    for (const job of selected) {
      const go = measured.go[job.id];
      const ts = measured.ts[job.id];
      if (job.type === 'plan' && !go.error && !ts.error) {
        assert.deepEqual(
          go.plan ?? [],
          ts.plan,
          `${job.id} returned different data files or deletes`,
        );
      }
    }
    report.blocks.push(measured);
    report.comparisons = summarize();
    await writeFile(
      join(temp, 'report.json'),
      JSON.stringify(report, null, 2) + '\n',
    );
    await rename(join(temp, 'report.json'), outputPath).catch(async (error) => {
      if (error.code !== 'EXDEV') {
        throw error;
      }
      const staging = outputPath + '.tmp';
      await writeFile(staging, await readFile(join(temp, 'report.json')));
      await rename(staging, outputPath);
    });
  }
} finally {
  await rm(temp, { recursive: true, force: true });
}
const parity = report.comparisons.filter(
  (row) => row.status === 'parity',
).length;
const invalid = report.comparisons.filter(
  (row) => row.status === 'invalid',
).length;
console.error(
  `${parity}/${cases.length} at most 5% slower than Go · ${invalid} invalid`,
);
if (invalid > 0) {
  process.exitCode = 1;
}
