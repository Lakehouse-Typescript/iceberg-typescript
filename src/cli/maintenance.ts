import { planSnapshotExpiration } from '../maintenance/expiration-plan.js';
import { array, string } from '../metadata/index.js';
import {
  id,
  invalid,
  selection,
  selectionOptions,
  timestamp,
} from './arguments.js';
import type { Arguments } from './arguments.js';
import { isRestCatalog } from './connection.js';
import type { Commands, Context } from './context.js';
import { jsonInput } from './input.js';
import { result } from './result.js';
import {
  fromOptions,
  rowWriteOptions,
  write,
  writeSettings,
} from './write.js';

const cutoffOptions = ['older-than', 'retain-last', 'clean-expired-metadata'];

function cleanupLevel(connection: Context['connection'], value: unknown) {
  const level = value ?? 'none';
  if (level !== 'none' && level !== 'metadata-only' && level !== 'all') {
    invalid('Snapshot cleanupLevel must be none, metadata-only, or all');
  }
  if (level !== 'none' && isRestCatalog(connection.catalog)) {
    invalid('Physical snapshot cleanup requires a local or SQL catalog table');
  }
  return level;
}

function expiration(args: Arguments) {
  const olderThan = args.text('older-than');
  const retainLast = args.integer('retain-last');
  return {
    ...(olderThan !== undefined && { olderThan: timestamp(olderThan) }),
    ...(retainLast !== undefined && { retainLast }),
    ...(args.flag('clean-expired-metadata') && {
      cleanExpiredMetadata: true,
    }),
  };
}

async function expirationPreview(
  connection: Context['connection'],
  target: string,
  options: ReturnType<typeof expiration>,
  level: ReturnType<typeof cleanupLevel> = 'none',
) {
  const plan = planSnapshotExpiration(
    (await connection.table(target)).metadata, options,
  );
  const { catalog } = connection;
  const needsGuard = isRestCatalog(catalog) &&
    !catalog.supportsSnapshotExpiration &&
    (options.cleanExpiredMetadata || plan.snapshotIds.length ||
      plan.refNames.length);
  return {
    ...plan,
    cleanupLevel: level,
    cleanExpiredMetadata: options.cleanExpiredMetadata === true,
    ...(needsGuard && {
      applyRequires: 'A REST catalog module with a metadata location guard',
    }),
  };
}

export const maintenanceCommands: Commands = {
  'partition-stats-write': write(
    'writePartitionStatistics',
    'TABLE [--snapshot ID]',
    'Compute and publish partition statistics',
    [...selectionOptions, 'options'],
    0,
    async (context) => [
      { ...(await writeSettings(context)), ...selection(context.args) },
    ],
  ),
  'ndv-stats-write': write(
    'writeDistinctValueStatistics',
    'TABLE --field-ids ID,...',
    'Compute and publish distinct-value sketches',
    [...selectionOptions, 'field-ids', 'options'],
    0,
    async (context) => [
      (context.args.names('field-ids') ?? invalid('Pass --field-ids')).map(
        (value) => {
          const number = Number(value);
          if (
            !/^\d+$/.test(value) ||
            !Number.isSafeInteger(number) ||
            number < 1
          ) {
            invalid('Field IDs must be positive integers');
          }
          return number;
        },
      ),
      { ...(await writeSettings(context)), ...selection(context.args) },
    ],
  ),
  'table-stats-write': write(
    'writeTableStatistics',
    'TABLE --input BLOBS [--snapshot ID | --ref NAME | --as-of TIME]',
    'Publish Puffin table statistics',
    [...selectionOptions, 'input', 'options'],
    0,
    async (context) => [
      array(await jsonInput(context), 'statistics blobs'),
      { ...(await writeSettings(context)), ...selection(context.args) },
    ],
  ),
  'table-stats-remove': write(
    'removeStatistics',
    'TABLE SNAPSHOT',
    'Remove registered Puffin table statistics for a snapshot',
    [],
    1,
    (context, [snapshot]) => [
      id(string(snapshot, 'command argument'), 'statistics snapshot'),
      ...(isRestCatalog(context.connection.catalog)
        ? [{ signal: context.signal }]
        : []),
    ],
  ),
  'partition-stats-remove': write(
    'removePartitionStatistics',
    'TABLE SNAPSHOT',
    'Remove registered partition statistics for a snapshot',
    [],
    1,
    (context, [snapshot]) => [
      id(string(snapshot, 'command argument'), 'statistics snapshot'),
      ...(isRestCatalog(context.connection.catalog)
        ? [{ signal: context.signal }]
        : []),
    ],
  ),
  compact: {
    usage: 'TABLE [--apply] [--options FILE]',
    description: 'Preview or run data file compaction',
    options: ['apply', ...rowWriteOptions],
    async run(context) {
      const [target] = context.args.positions(1);
      const operation = context.args.flag('apply')
        ? 'compact'
        : 'planCompaction';
      await context.output.result(
        result(
          await context.connection.apply(
            target,
            operation,
            await writeSettings(context),
          ),
        ),
      );
    },
  },
  'rewrite-manifests': write(
    'rewriteManifests',
    'TABLE [--refresh-statistics]',
    'Rewrite manifest files and optionally refresh v4 metrics',
    ['branch', 'options', 'refresh-statistics'],
    0,
    async (context) => [
      {
        ...(await writeSettings(context)),
        ...(context.args.flag('refresh-statistics') && {
          refreshStatistics: true,
        }),
      },
    ],
  ),
  'rewrite-position-deletes': write(
    'rewritePositionDeleteFiles',
    'TABLE',
    'Compact position deletes or migrate them to deletion vectors',
    ['branch', 'options'],
    0,
    fromOptions,
  ),
  'convert-equality-deletes': write(
    'convertEqualityDeletes',
    'TABLE',
    'Convert equality deletes into deletion vectors',
    ['branch', 'options'],
    0,
    fromOptions,
  ),
  'repair-file-metrics': write(
    'repairFileMetrics',
    'TABLE [--options FILE]',
    'Repair manifest file metrics from stored files',
    ['branch', 'options'],
    0,
    fromOptions,
  ),
  'plan-expiration': {
    usage: 'TABLE [--older-than TIME] [--retain-last N]',
    description: 'Show snapshot and reference expiration candidates',
    options: ['older-than', 'retain-last'],
    async run({ args, connection, output }) {
      const [target] = args.positions(1);
      await output.result(await expirationPreview(
        connection, target, expiration(args),
      ));
    },
  },
  'expire-snapshots': {
    usage: 'TABLE [--older-than TIME] [--retain-last N] [--apply]',
    description: 'Preview or expire snapshots (REST apply needs a guard)',
    options: [...cutoffOptions, 'apply', 'options'],
    async run(context) {
      const { args, connection, output, signal } = context;
      const [target] = args.positions(1);
      const settings = await args.options();
      const { cleanupLevel: configuredLevel, ...expirationSettings } =
        settings;
      const level = cleanupLevel(connection, configuredLevel);
      const options = {
        ...expirationSettings,
        signal,
        ...expiration(args),
      };
      if (
        options.cleanExpiredMetadata !== undefined &&
        typeof options.cleanExpiredMetadata !== 'boolean'
      ) {
        invalid('cleanExpiredMetadata must be a boolean');
      }
      if (args.flag('apply')) {
        await output.result(
          result(await connection.apply(target, 'expireSnapshots', {
            ...options,
            ...(!isRestCatalog(connection.catalog) && { cleanupLevel: level }),
          })),
        );
      } else {
        await output.result(await expirationPreview(
          connection, target, options, level,
        ));
      }
    },
  },
  'clean-orphan-files': write(
    'removeOrphanFiles',
    'TABLE [--older-than TIME] [--apply]',
    'Preview or remove unreferenced files',
    ['older-than', 'location', 'trusted-location', 'apply', 'options'],
    0,
    async (context) => {
      const { args } = context;
      const olderThan = args.text('older-than');
      const location = args.text('location');
      const trustedLocation = args.text('trusted-location');
      return [
        {
          ...(await writeSettings(context)),
          ...(olderThan !== undefined && {
            olderThan: new Date(Number(timestamp(olderThan))),
          }),
          ...(location !== undefined && { location }),
          ...(trustedLocation !== undefined && { trustedLocation }),
          dryRun: !args.flag('apply'),
        },
      ];
    },
  ),
};
