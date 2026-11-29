#!/usr/bin/env node
import process, { argv, stderr, stdout } from 'node:process';
import packageMetadata from '#package-metadata' with { type: 'json' };
import { hasErrorCode } from './errors.js';
import { invalid, parseCommand } from './cli/arguments.js';
import { catalogCommands } from './cli/catalog.js';
import { Connection } from './cli/connection.js';
import type { Commands } from './cli/context.js';
import { Output } from './cli/output.js';
import { maintenanceCommands } from './cli/maintenance.js';
import { readCommands } from './cli/read.js';
import { transactionCommands } from './cli/transaction.js';
import { writeCommands } from './cli/write.js';

const commands: Commands = {
  ...readCommands,
  ...writeCommands,
  ...catalogCommands,
  ...maintenanceCommands,
  ...transactionCommands,
};
const executable = 'iceberg-typescript';

function help(name?: string): string {
  if (name) {
    const command = Object.hasOwn(commands, name)
      ? commands[name]
      : undefined;
    if (!command) {
      invalid(`Unknown command ${name}`);
    }
    return [
      `${executable} ${name} ${command.usage}`,
      '',
      command.description,
      ...(command.options?.length
        ? [
            '',
            'Command options',
            ...command.options.map((option) => `  --${option}`),
            ...(command.options.includes('options')
              ? ['  --options-module']
              : []),
          ]
        : []),
      '',
      `Run ${executable} --help for connection and output options.`,
      '',
    ].join('\n');
  }
  return [
    `Usage: ${executable} COMMAND [ARGUMENTS] [OPTIONS]`,
    '',
    'Targets are local tables, metadata JSON paths, or catalog identifiers.',
    '  --rest URI                 Connect to an Iceberg REST catalog',
    '  --sqlite DATABASE          Open a SQLite catalog with --warehouse',
    '  --config FILE              Load JSON connection settings or profiles',
    '  --catalog NAME             Select a profile from the config',
    '  --catalog-module FILE      Load a catalog connection from an ES module',
    '  --file-io-module FILE      Load a storage adapter from an ES module',
    '  --table-location URI       Set the base location of a relocatable table',
    '  --allow-local-io           Enable local files for trusted REST catalogs',
    '  --output text|json|ndjson  Select output format. --json selects JSON',
    '  --lossless                 Tag 64-bit integers in JSON and NDJSON',
    '  --version                  Print the package version',
    '',
    'Commands',
    ...Object.entries(commands)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([key, command]) => `  ${key.padEnd(28)} ${command.description}`),
    '',
    `Run ${executable} COMMAND --help for command-specific options.`,
    '',
  ].join('\n');
}

async function run(): Promise<void> {
  const { command, name, args } = parseCommand(argv.slice(2), commands);
  if (args.flag('version')) {
    stdout.write(packageMetadata.version + '\n');
  } else if (name === 'help' || args.flag('help') || !command) {
    stdout.write(help(name === 'help' ? args.positions(0, 1)[0] : name));
  } else {
    const output = new Output(args);
    const control = new AbortController();
    const stop = (signal: NodeJS.Signals) => {
      process.exitCode = signal === 'SIGINT' ? 130 : 143;
      control.abort();
    };
    process.once('SIGINT', stop);
    process.once('SIGTERM', stop);
    const { signal } = control;
    let connection: Connection | undefined;
    try {
      connection = await Connection.open(args, signal);
      await command.run({ args, connection, output, signal });
    } finally {
      process.removeListener('SIGINT', stop);
      process.removeListener('SIGTERM', stop);
      await connection?.close();
    }
  }
}

stdout.on('error', (error: Error) => {
  if (!hasErrorCode(error, 'EPIPE')) {
    process.exitCode ??= 1;
  }
});
try {
  await run();
} catch (error) {
  if (!hasErrorCode(error, 'EPIPE')) {
    const message = error instanceof Error ? error.message : String(error);
    const code =
      error &&
      typeof error === 'object' &&
      'icebergCode' in error &&
      typeof error.icebergCode === 'string'
        ? error.icebergCode
        : undefined;
    const label = code === undefined ? '' : ` [${code}]`;
    const retry = code === 'COMMIT_STATE_UNKNOWN'
      ? ' Verify the catalog state before retrying.'
      : '';
    stderr.write(`${executable}${label}: ${message}${retry}\n`);
    process.exitCode ??= hasErrorCode(error, 'ABORT_ERR') ? 130 : 1;
  }
}
