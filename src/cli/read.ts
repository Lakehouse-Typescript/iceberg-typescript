import {
  array,
  object,
  schemaFor,
  selectSnapshot,
  string,
} from '../metadata/index.js';
import { missingDependency } from '../errors.js';
import type { DeepReadonly, Field, TableMetadata } from '../metadata/index.js';
import type { ScanAggregate } from '../scan/aggregates.js';
import type { ScanOptions } from '../scan/planning/options.js';
import type { MetadataTableType } from '../metadata-tables/index.js';
import { scanSchema } from '../scan/planning/scan-schema.js';
import {
  id,
  invalid,
  scanOptions,
  selection,
  selectionOptions,
  type Arguments,
  type Command,
} from './arguments.js';
import { isRestCatalog, identifier } from './connection.js';
import type { Commands, Context } from './context.js';
import { jsonInput } from './input.js';
import { requirePredicate } from './predicate.js';
import { checkValidationOptions, verifyRows } from './validation.js';
import { tableStatisticsCommand } from './table-statistics.js';
import { incrementalBound } from './incremental-bound.js';
import {
  incrementalOptions,
  metadataTables,
  selectionUsage,
} from './read-options.js';

function aggregateRequest(value: unknown): ScanAggregate {
  const { op, column } = object(value, 'aggregate');
  const path =
    typeof column === 'string' || column === undefined
      ? column
      : array(column, 'column reference').map((name) =>
          string(name, 'column'),
        );
  if (op === 'count') {
    return { op, ...(path !== undefined && { column: path }) };
  }
  if (
    path !== undefined &&
    (op === 'count-null' || op === 'min' || op === 'max')
  ) {
    return { op, column: path };
  }
  return invalid('Expected count or a count-null, min, or max with a column');
}

function reads(args: Arguments) {
  const where = args.json('where');
  const columns = args.names('columns');
  const limit = args.integer('limit');
  const planning = args.oneOf('planning', ['client', 'server']);
  return {
    ...(where !== undefined && { where: requirePredicate(where) }),
    ...(columns !== undefined && { columns }),
    ...(limit !== undefined && { limit }),
    ...(planning !== undefined && { planning }),
    ...(args.flag('lineage') && { lineage: true }),
  } satisfies ScanOptions & { planning?: 'client' | 'server' };
}

async function scan(context: Context) {
  const options = {
    ...(await context.args.options()),
    ...reads(context.args),
    ...selection(context.args),
    signal: context.signal,
  };
  if (
    options.planning !== undefined &&
    !isRestCatalog(context.connection.catalog)
  ) {
    invalid('Scan planning mode requires a REST catalog');
  }
  if (options.where !== undefined) {
    requirePredicate(options.where);
  }
  return options;
}

function incremental(context: Context) {
  const { args, signal } = context;
  const branch = args.text('branch');
  const to = incrementalBound(args.text('to'), 'to');
  const from = incrementalBound(args.text('from'), 'from');
  const { planning: _planning, ...options } = reads(args);
  return {
    ...options,
    signal,
    ...(branch !== undefined && { branch }),
    ...(from !== undefined && { fromSnapshotExclusive: from }),
    ...(to !== undefined && { toSnapshot: to }),
  };
}

async function files(
  context: Context,
  target: string,
  settings: Awaited<ReturnType<typeof scan>>,
) {
  const { connection } = context;
  if (isRestCatalog(connection.catalog)) {
    return connection.catalog.planTableFiles(identifier(target), settings);
  }
  const table = await connection.openTable(target);
  return {
    metadataLocation: table.metadataLocation,
    tasks: await table.planFiles(settings),
  };
}

function schemaSelection(
  metadata: DeepReadonly<TableMetadata>,
  args: Arguments,
) {
  const options = selection(args);
  const snapshot = selectSnapshot(metadata, options);
  const schema = snapshot
    ? scanSchema(metadata, snapshot, options)
    : schemaFor(metadata);
  return { snapshot, schema };
}

function summary(
  metadata: DeepReadonly<TableMetadata>,
  metadataLocation: string | undefined,
  args: Arguments,
) {
  const { snapshot, schema } = schemaSelection(metadata, args);
  return {
    formatVersion: metadata['format-version'],
    uuid: metadata['table-uuid'],
    location: metadata.location,
    metadataLocation,
    snapshot,
    snapshotCount: metadata.snapshots?.length ?? 0,
    schema,
    partitionSpecId: metadata['default-spec-id'],
    sortOrderId: metadata['default-sort-order-id'],
    properties: metadata.properties,
  };
}

function schemaColumns(fields: readonly DeepReadonly<Field>[]): unknown[] {
  return fields.map((field) => ({
    id: field.id,
    name: field.name,
    type: field.type,
    required: field.required,
    ...(field.doc && { doc: field.doc }),
  }));
}

const metadataDescriptions: readonly (readonly [
  MetadataTableType,
  string,
])[] = [
  ['history', 'Current snapshot history'],
  ['snapshots', 'Retained snapshots'],
  ['refs', 'Snapshot branches and tags'],
  ['manifests', 'Manifest files for a snapshot'],
  ['entries', 'Entries for a snapshot'],
  ['partitions', 'Live file and delete counts by partition'],
  ['delete_files', 'Delete files for a snapshot'],
  ['position_deletes', 'Deleted row positions for a snapshot'],
  ['metadata_log_entries', 'Metadata file history'],
];

const metadataCommands: Commands = Object.fromEntries(
  metadataDescriptions.map(
    ([type, description]): [string, Command<Context>] => [
      type.replaceAll('_', '-'),
      {
        usage: `TABLE ${selectionUsage}`,
        description,
        options: selectionOptions,
        async run({ args, connection, output, signal }) {
          const [target] = args.positions(1);
          const table = await connection.openTable(target);
          await output.rows(
            table.scanMetadata(type, { ...selection(args), signal }),
          );
        },
      },
    ],
  ),
);

export const readCommands: Commands = {
  ...metadataCommands,
  aggregate: {
    usage: [
      `TABLE --input AGGREGATES ${selectionUsage}`,
      '[--where JSON] [--options FILE]',
    ].join(' '),
    description: 'Compute count, null count, minimum, and maximum',
    options: [...selectionOptions, 'input', 'where', 'options'],
    async run(context) {
      const { args, connection, output } = context;
      const [target] = args.positions(1);
      const input = array(await jsonInput(context), 'aggregates').map(
        aggregateRequest,
      );
      const table = await connection.openTable(target);
      await output.result(await table.aggregate(input, await scan(context)));
    },
  },
  'describe-file': {
    usage: 'TABLE FILE [--options FILE]',
    description: 'Inspect an existing data file before appending it',
    options: ['options'],
    async run({ args, connection, output }) {
      const [target, path] = args.positions(2);
      const table = await connection.openTable(target);
      await output.result(
        await table.describeDataFile(path, {
          ...(await args.options()),
        }),
      );
    },
  },
  'append-file-plan': {
    usage: [
      'TABLE [--from SNAPSHOT] [--to SNAPSHOT] [--branch NAME] [--where JSON]',
      '[--planning client|server]',
    ].join(' '),
    description: 'List files appended across a snapshot range',
    options: ['from', 'to', 'branch', 'where', 'planning'],
    async run(context) {
      const [target] = context.args.positions(1);
      const planning = context.args.oneOf('planning', ['client', 'server']);
      const settings = incremental(context);
      const { catalog } = context.connection;
      if (isRestCatalog(catalog)) {
        const table = identifier(target);
        if (planning === 'server') {
          const { tasks } = await catalog.planTableAppendScan(table, {
            ...settings,
            planning,
          });
          await context.output.rows(tasks);
          return;
        }
        if (planning === undefined) {
          const loaded = await catalog.loadTableMetadata(table, {
            signal: context.signal,
          });
          if (loaded.config['scan-planning-mode'] === 'server') {
            const { tasks } = await catalog.planTableAppendScan(table, {
              ...settings,
              planning: 'server',
            });
            await context.output.rows(tasks);
            return;
          }
        }
      } else if (planning !== undefined) {
        invalid('Scan planning mode requires a REST catalog');
      }
      const table = await context.connection.openTable(target);
      await context.output.rows(
        await table.planAppendFiles(settings),
      );
    },
  },
  info: {
    usage: `TABLE ${selectionUsage}`,
    description: 'Show table and snapshot details',
    options: selectionOptions,
    async run({ args, connection, output }) {
      const [target] = args.positions(1);
      const table = await connection.table(target);
      await output.result(
        summary(table.metadata, table.metadataLocation, args),
      );
    },
  },
  metadata: {
    usage: 'TABLE',
    description: 'Print the parsed table metadata',
    async run({ args, connection, output }) {
      const [target] = args.positions(1);
      await output.result((await connection.table(target)).metadata);
    },
  },
  schema: {
    usage: `TABLE ${selectionUsage}`,
    description: 'Print the schema and column defaults',
    options: selectionOptions,
    async run({ args, connection, output }) {
      const [target] = args.positions(1);
      const { metadata } = await connection.table(target);
      await output.result(schemaSelection(metadata, args).schema);
    },
  },
  columns: {
    usage: `TABLE ${selectionUsage}`,
    description: 'List top-level columns and field IDs',
    options: selectionOptions,
    async run({ args, connection, output }) {
      const [target] = args.positions(1);
      const { metadata } = await connection.table(target);
      const { schema } = schemaSelection(metadata, args);
      await output.rows(schemaColumns(schema.fields));
    },
  },
  files: {
    usage: [
      `TABLE ${selectionUsage} [--where JSON]`,
      '[--planning client|server] [--options FILE]',
    ].join(' '),
    description: 'Plan live data files with their deletes and residuals',
    options: [...selectionOptions, 'where', 'planning', 'options'],
    async run(context) {
      const [target] = context.args.positions(1);
      const { tasks } = await files(context, target, await scan(context));
      await context.output.rows(tasks);
    },
  },
  scan: {
    usage: [
      `TABLE ${selectionUsage} [--where JSON] [--columns NAME,...]`,
      '[--limit N] [--lineage]',
      '[--planning client|server] [--options FILE]',
    ].join(' '),
    description: 'Stream selected rows',
    options: scanOptions,
    async run(context) {
      const [target] = context.args.positions(1);
      const table = await context.connection.table(target);
      await context.output.rows(table.scan(await scan(context)).rows());
    },
  },
  arrow: {
    usage: [
      `TABLE ${selectionUsage} [--where JSON] [--columns NAME,...]`,
      '[--limit N] [--lineage]',
      '[--planning client|server] [--options FILE] > file.arrow',
    ].join(' '),
    description: 'Stream rows as Arrow IPC',
    options: scanOptions,
    async run(context) {
      const [target] = context.args.positions(1);
      const options = await scan(context);
      const { scanArrowIPC } = await import('../entrypoints/arrow.js');
      const table = await context.connection.table(target);
      await context.output.bytes(scanArrowIPC(table, options))
        .catch((error: unknown) => {
          throw missingDependency(error, 'arrow-typescript');
        });
    },
  },
  count: {
    usage: [
      `TABLE ${selectionUsage} [--where JSON]`,
      '[--planning client|server] [--options FILE]',
    ].join(' '),
    description: 'Count visible rows',
    options: [...selectionOptions, 'where', 'planning', 'options'],
    async run(context) {
      const [target] = context.args.positions(1);
      const table = await context.connection.table(target);
      await context.output.result(await table.countRows(await scan(context)));
    },
  },
  inspect: {
    usage: `TABLE METADATA_TABLE ${selectionUsage}`,
    description: 'Read an Iceberg metadata table',
    options: selectionOptions,
    async run({ args, connection, output, signal }) {
      const [target, name] = args.positions(2);
      const type = metadataTables.find((candidate) => candidate === name);
      if (!type) {
        invalid(`Choose a metadata table from ${metadataTables.join(', ')}`);
      }
      const table = await connection.openTable(target);
      await output.rows(
        table.scanMetadata(type, { ...selection(args), signal }),
      );
    },
  },
  validate: {
    usage: [
      `TABLE ${selectionUsage} [--planning client|server] [--verify-rows]`,
      '[--options FILE]',
    ].join(' '),
    description: 'Check scan planning or read every row with --verify-rows',
    options: [...selectionOptions, 'planning', 'verify-rows', 'options'],
    async run(context) {
      const [target] = context.args.positions(1);
      const options = await scan(context);
      const verify = context.args.flag('verify-rows');
      checkValidationOptions(options, verify);
      if (verify) {
        const table = await context.connection.table(target);
        await context.output.result({
          valid: true,
          validation: 'rows',
          metadataLocation: table.metadataLocation,
          ...await verifyRows(table, options),
        });
      } else {
        const { metadataLocation, tasks } =
          await files(context, target, options);
        await context.output.result({
          valid: true,
          validation: 'planning',
          metadataLocation,
          dataFiles: tasks.length,
        });
      }
    },
  },
  appends: {
    usage: [
      'TABLE [--from SNAPSHOT] [--to SNAPSHOT] [--branch NAME] [--where JSON]',
      '[--columns NAME,...] [--limit N] [--lineage]',
    ].join(' '),
    description: 'Stream rows appended across a snapshot range',
    options: incrementalOptions,
    async run(context) {
      const [target] = context.args.positions(1);
      const { catalog } = context.connection;
      const options = incremental(context);
      const rows = isRestCatalog(catalog)
        ? catalog.scanAppends(identifier(target), options)
        : (await context.connection.openTable(target)).scanAppends(options);
      await context.output.rows(rows);
    },
  },
  changes: {
    usage: [
      'TABLE [--from SNAPSHOT] [--to SNAPSHOT] [--branch NAME] [--where JSON]',
      '[--columns NAME,...] [--limit N] [--lineage]',
      '[--mode logical|file] [--compute-updates]',
      '[--identifier-columns NAME,...]',
    ].join(' '),
    description: 'Stream a row changelog across a snapshot range',
    options: [
      ...incrementalOptions,
      'mode',
      'compute-updates',
      'identifier-columns',
    ],
    async run(context) {
      const [target] = context.args.positions(1);
      const { catalog } = context.connection;
      const mode = context.args.oneOf('mode', ['logical', 'file']);
      const identifierColumns = context.args.names('identifier-columns');
      const options = {
        ...incremental(context),
        ...(mode !== undefined && { mode }),
        ...(identifierColumns !== undefined && { identifierColumns }),
        computeUpdates: context.args.flag('compute-updates'),
      };
      const rows = isRestCatalog(catalog)
        ? catalog.scanChanges(identifier(target), options)
        : (await context.connection.openTable(target)).scanChanges(options);
      await context.output.rows(rows);
    },
  },
  diff: {
    usage: 'TABLE FROM TO',
    description: 'Compare the files in two snapshots',
    async run({ args, connection, output, signal }) {
      const [target, from, to] = args.positions(3);
      const table = await connection.openTable(target);
      await output.result(
        await table.diffSnapshotFiles(id(from, 'from'), id(to, 'to'), {
          signal,
        }),
      );
    },
  },
  'partition-stats': {
    usage: `TABLE ${selectionUsage} [--compute] [--options FILE]`,
    description: 'Read published partition statistics or compute them',
    options: [...selectionOptions, 'compute', 'options'],
    async run({ args, connection, output, signal }) {
      const [target] = args.positions(1);
      const table = await connection.openTable(target);
      const options = {
        ...(await args.options()),
        ...selection(args),
        signal,
      };
      await output.rows(
        args.flag('compute')
          ? await table.computePartitionStatistics(options)
          : table.scanPartitionStatistics(options),
      );
    },
  },
  'table-stats': tableStatisticsCommand,
};
