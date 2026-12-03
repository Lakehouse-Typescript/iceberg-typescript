import { spawn } from 'node:child_process';
import { readdir, rename } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const c8 = fileURLToPath(
  new URL('../node_modules/c8/bin/c8.js', import.meta.url),
);
const config = fileURLToPath(new URL('./coverage.json', import.meta.url));
const tests = fileURLToPath(new URL('./run-unit-tests.mjs', import.meta.url));
const args = process.argv.slice(2);
const shard = args[0] === '--shard' ? args[1] : undefined;
if (
  (args.length !== 2 && args.length !== 0) ||
  (args.length === 2 && args[0] !== '--shard') ||
  (shard !== undefined && !/^([1-9]\d*)\/([1-9]\d*)$/u.test(shard))
) {
  throw new Error('Expected --shard <index>/<count>');
}
const shardNumber = shard ? Number(shard.split('/')[0]) : undefined;
const shardCount = shard ? Number(shard.split('/')[1]) : undefined;
if (
  shardNumber !== undefined && shardCount !== undefined &&
  (!Number.isSafeInteger(shardNumber) ||
    !Number.isSafeInteger(shardCount) || shardNumber > shardCount)
) {
  throw new Error('Shard must use positive safe integers within its count');
}
const coverageDirectory = fileURLToPath(
  new URL('../coverage/tmp/', import.meta.url),
);
const c8Args = [
  c8,
  '--config',
  config,
  ...(shard ? ['--check-coverage=false', '--reporter=text-summary'] : []),
  process.execPath,
  tests,
  '--concurrency=1',
  ...(shard ? [`--shard=${shard}`] : []),
];
const child = spawn(process.execPath, c8Args, {
  cwd: root,
  stdio: 'inherit',
});

child.once('error', (error) => {
  console.error(error);
  process.exitCode = 1;
});
child.once('exit', async (code) => {
  if (shard) {
    try {
      const prefix = shard.replace('/', '-') + '-';
      const files = await readdir(coverageDirectory);
      await Promise.all(
        files.filter((file) => file.endsWith('.json')).map((file) => rename(
          join(coverageDirectory, file),
          join(coverageDirectory, prefix + file),
        )),
      );
    } catch (error) {
      if (error.code !== 'ENOENT') {
        console.error(error);
        process.exitCode = 1;
        return;
      }
    }
  }
  process.exitCode = code ?? 1;
});
