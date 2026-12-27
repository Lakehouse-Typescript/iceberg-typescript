import { spawn } from 'node:child_process';
import { cp, mkdir, mkdtemp, rm, symlink } from 'node:fs/promises';
import { availableParallelism, tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { verifyRelease } from './release-checksums.mjs';

const root = fileURLToPath(new URL('..', import.meta.url));
const npm = process.env.npm_execpath;
const node = process.execPath;
const concurrency = String(Math.min(8, availableParallelism()));
const reference = 'interop/verification.mjs';
const javaInterop = 'interop/java.test.mjs';
const javaTests = [javaInterop, 'interop/postgres.test.mjs'];
const javaRest = [
  'interop/rest-java.test.mjs',
  'interop/sqlite.test.mjs',
  'interop/sqlite-retention.test.mjs',
  'interop/sqlite-view.test.mjs',
];

function run(command, args, env = process.env, cwd = root) {
  return new Promise((done, fail) => {
    const start = performance.now();
    const label = [command === node ? 'node' : command, ...args].join(' ');
    const child = spawn(command, args, { cwd, env, stdio: 'inherit' });
    child.once('error', fail);
    child.once('exit', (code, signal) => {
      const elapsed = ((performance.now() - start) / 1000).toFixed(1);
      console.log(`[${elapsed}s] ${label}`);
      if (code === 0) {
        done();
      } else {
        fail(new Error(`${label} exited with ${signal ?? code}`));
      }
    });
  });
}

function script(name, ...args) {
  return run(node, [npm, 'run', name, ...(args.length ? ['--', ...args] : [])]);
}

async function parallel(...jobs) {
  const results = await Promise.allSettled(jobs);
  const errors = results.flatMap((result) =>
    result.status === 'rejected' ? [result.reason] : [],
  );
  if (errors.length) {
    throw new AggregateError(errors, 'CI checks failed');
  }
}

async function lint(name) {
  try {
    await script(name);
  } catch (error) {
    console.warn('Lint warning:', error.message);
  }
}

function checks() {
  return parallel(lint('lint'), lint('lint:types'));
}

function tests(...files) {
  const report = process.env.ICEBERG_CI_JUNIT;
  const testConcurrency = files.includes(javaInterop) ? '1' : concurrency;
  const reporters = report ? [
    '--test-reporter-destination=stdout', '--test-reporter=junit',
    '--test-reporter-destination=' + report,
  ] : [];
  return run(node, [
    '--test',
    '--test-reporter=dot',
    ...reporters,
    '--test-concurrency=' + testConcurrency,
    ...files,
  ]);
}

function nodeTests(shard = '1/1') {
  const unit = run(node, [
    join(root, 'scripts/run-unit-tests.mjs'),
    '--shard=' + shard,
    '--concurrency=' + concurrency,
  ]);
  return shard.startsWith('1/')
    ? parallel(
      script('test:types'), tests('conformance/catalog/*.test.mjs'), unit,
    )
    : unit;
}

function requireEnv(...names) {
  const missing = names.filter((name) => !process.env[name]);
  if (missing.length) {
    throw new Error('Set ' + missing.join(', ') + ' before running this suite');
  }
}

function runtimeTests(mode) {
  if (mode === 'java') {
    return ['./test', reference, ...javaTests];
  }
  if (mode !== 'unit') {
    throw new Error('Expected unit or java runtime tests');
  }
  return ['./test', reference];
}

async function isolatedNode(job = 'fast', ...args) {
  if (job !== 'fast' && job !== 'node') {
    throw new Error('Expected fast or node for isolated CI');
  }
  const cache = join(root, 'node_modules', '.cache');
  await mkdir(cache, { recursive: true });
  const dir = await mkdtemp(join(cache, 'iceberg-ci-'));
  const inputs = [
    '.github', '.gitignore', '.oxlintrc.json', 'LICENSE', 'README.md',
    'THIRD_PARTY_NOTICES', 'benchmarks', 'conformance', 'docs', 'interop',
    'package-lock.json', 'package.json', 'scripts', 'src', 'test',
    'tsconfig.json',
  ];
  try {
    await parallel(
      ...inputs.map((name) => cp(join(root, name), join(dir, name), {
        recursive: true,
        filter: (path) => path !== join(root, 'interop', 'target'),
      })),
      symlink(
        join(root, 'node_modules'), join(dir, 'node_modules'), 'junction',
      ),
    );
    await run('git', ['init', '--quiet'], process.env, dir);
    await run(node, [npm, 'run', 'ci', '--', job, ...args], process.env, dir);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

const jobs = {
  fast: async () => {
    await parallel(lint('lint'), script('test:coverage'));
  },
  check: checks,
  isolated: isolatedNode,
  workflows: () => run('bash', ['scripts/lint-workflows.sh']),
  node: async (mode = 'compile', shard = '1/1') => {
    if (mode !== 'compile' && mode !== 'checked') {
      throw new Error('Expected compile or checked Node tests');
    }
    if (mode === 'checked' && shard.startsWith('1/')) {
      await script('lint:types', '--build');
    } else {
      await script('build');
    }
    await nodeTests(shard);
  },
  verify: async () => {
    await script('build');
    await tests(reference);
  },
  bun: async (mode = 'unit') => {
    await script('build');
    await run('bun', [
      'test', '--parallel=4', '--timeout=120000', ...runtimeTests(mode),
    ]);
  },
  deno: async (mode = 'unit') => {
    await script('build');
    await run('deno', [
      'test', '-A', '--no-check', '--no-lock', '--node-modules-dir=manual',
      '--parallel', ...runtimeTests(mode),
    ], { ...process.env, DENO_JOBS: process.env.DENO_JOBS ?? '4' });
  },
  'deno-permissions': async () => {
    const path = 'test/runtime/deno-permissions.mjs';
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-permissions-'));
    try {
      const outside = await mkdtemp(join(dir, 'outside-'));
      await run(node, [path, 'seed', outside]);
      const warehouse = await mkdtemp(join(dir, 'warehouse-'));
      await run('deno', [
        'run', '--no-lock', '--node-modules-dir=manual', '--no-prompt',
        '--allow-read=' + root + ',' + warehouse,
        '--allow-write=' + warehouse, path, 'check', warehouse, outside,
      ]);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  },
  java: async () => {
    await script('build');
    const shard = process.env.ICEBERG_JAVA_TEST_SHARD;
    const files = shard && !shard.startsWith('1/') ? [javaInterop] : javaTests;
    await tests(...files);
  },
  'java-rest': async () => {
    requireEnv('ICEBERG_REST_FIXTURE_JAR');
    await script('build');
    await tests(...javaRest);
  },
  catalogs: async (archives) => {
    requireEnv(
      'ICEBERG_POLARIS_BIN', 'ICEBERG_LAKEKEEPER_BIN',
      'ICEBERG_NESSIE_JAR', 'ICEBERG_GRAVITINO_HOME', 'ICEBERG_SILO_BIN',
      'ICEBERG_LAKEKEEPER_TEST_URL', 'ICEBERG_GRAVITINO_AWS_BUNDLE',
      'ICEBERG_GRAVITINO_JDBC_DRIVER',
    );
    if (archives) {
      const files = await verifyRelease(resolve(archives));
      await run(node, ['--test', 'interop/rest-catalogs.test.mjs'], {
        ...process.env, ICEBERG_CATALOG_ARCHIVE: files.full,
      });
      return;
    }
    await script('test:catalogs');
  },
  'cloud-wire': async (archives) => {
    if (!archives) {
      await script('test:cloud-wire');
      return;
    }
    const files = await verifyRelease(resolve(archives));
    await script('build');
    await run(node, ['--test', 'interop/cloud-catalog-wire.test.mjs'], {
      ...process.env, ICEBERG_CATALOG_ARCHIVE: files.full,
    });
  },
  engines: async (archives) => {
    requireEnv(
      'ICEBERG_CLICKHOUSE_BIN', 'ICEBERG_DUCKDB_BIN', 'ICEBERG_LAKEKEEPER_BIN',
      'ICEBERG_SILO_BIN', 'ICEBERG_LAKEKEEPER_TEST_URL',
    );
    if (!archives) {
      await script('test:engines');
      return;
    }
    const files = await verifyRelease(resolve(archives));
    await run(node, ['--test', 'interop/engine-guides.test.mjs'], {
      ...process.env, ICEBERG_CATALOG_ARCHIVE: files.full,
    });
  },
  'cloud-catalogs': async (archives) => {
    const names = [
      'ICEBERG_GLUE_TEST_WAREHOUSE', 'ICEBERG_S3TABLES_TEST_WAREHOUSE',
      'ICEBERG_BIGLAKE_TEST_WAREHOUSE', 'ICEBERG_ONELAKE_TEST_WAREHOUSE',
      'ICEBERG_DATABRICKS_TEST_WAREHOUSE',
    ];
    if (!names.some((name) => process.env[name])) {
      throw new Error(
        'Configure a cloud sandbox with one of: ' + names.join(', '),
      );
    }
    if (!archives) {
      await script('test:catalogs:cloud');
      return;
    }
    const files = await verifyRelease(resolve(archives));
    await run(node, ['--test', 'interop/cloud-catalogs.test.mjs'], {
      ...process.env, ICEBERG_CATALOG_ARCHIVE: files.full,
    });
  },
  storage: async () => {
    requireEnv(
      'ICEBERG_REST_FIXTURE_JAR', 'ICEBERG_S3MOCK_JAR',
      'ICEBERG_FAKE_GCS_SERVER', 'ICEBERG_AZURITE_BLOB',
    );
    await script('build');
    await tests('interop/s3.test.mjs', 'interop/gcs.test.mjs',
      'interop/azure.test.mjs');
  },
  web: async (archives) => {
    if (!archives) {
      await script('test:web');
      return;
    }
    const files = await verifyRelease(resolve(archives));
    await run(node, ['--test', 'test/web/integration.mjs'], {
      ...process.env, ICEBERG_WEB_ARCHIVE: files.full,
    });
  },
  spark: async (archives = 'release') => {
    requireEnv('ICEBERG_REST_FIXTURE_JAR', 'ICEBERG_SPARK_SQL',
      'ICEBERG_SPARK_RUNTIME_JAR');
    const files = await verifyRelease(resolve(archives));
    await run(node, ['--test', 'interop/spark.mjs'], {
      ...process.env, ICEBERG_SPARK_ARCHIVE: files.full,
    });
  },
  pack: (archives = 'release') => script('pack:release', resolve(archives)),
  package: async (runtime = 'node', archives = 'release') => {
    const dir = resolve(archives);
    await verifyRelease(dir);
    await script('test:package', runtime, dir);
  },
  release: async (archives = 'release') => {
    await jobs.pack(archives);
    await jobs.package('node', archives);
  },
};

const [job = 'isolated', ...args] = process.argv.slice(2);
if (!npm || !Object.hasOwn(jobs, job)) {
  console.error('Usage: npm run ci -- [' + Object.keys(jobs).join(' | ') + ']');
  process.exitCode = 1;
} else {
  const start = performance.now();
  try {
    await jobs[job](...args);
  } catch (error) {
    console.error(error);
    process.exitCode = 1;
  } finally {
    const seconds = ((performance.now() - start) / 1000).toFixed(1);
    console.log(`CI ${job}: ${seconds}s`);
  }
}
