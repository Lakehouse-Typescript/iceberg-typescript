import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';

export async function availablePort() {
  const listener = createServer().listen(0, '127.0.0.1');
  await once(listener, 'listening');
  const number = listener.address().port;
  await new Promise((resolve) => listener.close(resolve));
  return number;
}

export async function startFixture(
  processes,
  command,
  args,
  url,
  env = process.env,
) {
  const child = spawn(command, args, {
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let log = '';
  let failure;
  for (const stream of [child.stdout, child.stderr]) {
    stream.setEncoding('utf8');
    stream.on('data', (chunk) => {
      log = (log + chunk).slice(-12000);
    });
  }
  child.on('error', (error) => {
    failure = error;
  });
  const stopped = once(child, 'close').catch(() => {});
  processes.push(async () => {
    child.kill();
    await stopped;
  });
  const deadline = Date.now() + 60_000;
  for (;;) {
    if (failure || child.exitCode !== null || Date.now() > deadline) {
      throw new Error('Fixture failed to start\n' + log, { cause: failure });
    }
    if (
      await fetch(url)
        .then((result) => result.ok)
        .catch(() => false)
    ) {
      return;
    }
    await delay(100);
  }
}
