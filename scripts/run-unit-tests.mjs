import { spawn } from 'node:child_process';
import { availableParallelism } from 'node:os';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
let concurrency = Math.min(8, availableParallelism());
let shard;

for (const argument of process.argv.slice(2)) {
  if (argument.startsWith('--concurrency=')) {
    concurrency = Number(argument.slice('--concurrency='.length));
    if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
      throw new Error('Test concurrency must be a positive integer');
    }
  } else if (argument.startsWith('--shard=')) {
    shard = argument.slice('--shard='.length);
  } else {
    throw new Error(`Unknown test option: ${argument}`);
  }
}

const reporters = process.env.ICEBERG_CI_JUNIT
  ? [
    '--test-reporter=dot',
    '--test-reporter-destination=stdout',
    '--test-reporter=junit',
    `--test-reporter-destination=${process.env.ICEBERG_CI_JUNIT}`,
  ]
  : ['--test-reporter=dot'];
const args = [
  '--test',
  ...reporters,
  `--test-concurrency=${concurrency}`,
  ...(shard ? [`--test-shard=${shard}`] : []),
  'test/**/*.test.mjs',
];
const child = spawn(process.execPath, args, {
  cwd: root,
  stdio: 'inherit',
});

child.once('error', (error) => {
  console.error(error);
  process.exitCode = 1;
});
child.once('exit', (code) => {
  process.exitCode = code ?? 1;
});
