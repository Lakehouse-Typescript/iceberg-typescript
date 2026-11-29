import {
  array,
  isRecord,
  object,
  string,
  validateSchema,
} from '../metadata/index.js';
import { LocalTable } from '../table/local-table.js';
import {
  formatVersion, id, invalid, refRetention, timestamp,
} from './arguments.js';
import type { Command } from './arguments.js';
import { isRestCatalog, identifier, invoke } from './connection.js';
import type { Commands, Context } from './context.js';
import { decodeRowValue, inputRows, jsonInput, readJson } from './input.js';
import { requirePredicate } from './predicate.js';

type OperationArguments = (
  context: Context,
  items: readonly string[],
) => readonly unknown[] | Promise<readonly unknown[]>;

export const rowWriteOptions = ['branch', 'format', 'options'];
const ingestOptions = [...rowWriteOptions, 'input', 'input-format'];

function updateVersion(value: string): 2 | 3 | 4 {
  const selected = formatVersion(value);
  if (selected === undefined || selected === 1) {
    invalid('Choose upgrade version 2, 3, or 4');
  }
  return selected;
}

export async function writeSettings({ args, signal }: Context) {
  const branch = args.text('branch');
  const format = args.oneOf('format', ['avro', 'orc', 'parquet']);
  return {
    ...(await args.options()),
    signal,
    ...(format !== undefined && { format }),
    ...(branch !== undefined && { branch }),
  };
}

export function result(value: unknown): unknown {
  if (value && typeof value === 'object' && 'metadata' in value) {
    const metadata = value.metadata;
    if (
      isRecord(metadata) &&
      typeof metadata['format-version'] === 'number'
    ) {
      return {
        metadataLocation:
          'metadataLocation' in value ? value.metadataLocation : undefined,
        formatVersion: metadata['format-version'],
        currentSnapshotId: metadata['current-snapshot-id'] ?? null,
      };
    }
  }
  return value ?? { ok: true };
}

export function write(
  operation: string,
  usage: string,
  description: string,
  options: readonly string[],
  extra: number,
  build: OperationArguments,
): Command<Context> {
  return {
    usage,
    description,
    options,
    async run(context) {
      const { args, connection, output } = context;
      const [target, ...items] = args.positions(extra + 1);
      const values = await build(context, items);
      await output.result(
        result(
          await connection.apply(
            string(target, 'table'),
            operation,
            ...values,
          ),
        ),
      );
    },
  };
}

async function fromInput(context: Context): Promise<readonly unknown[]> {
  return [await jsonInput(context), await writeSettings(context)];
}

async function rows(context: Context): Promise<readonly unknown[]> {
  context.args.required('input');
  const [target] = context.args.positions(1);
  const { schema } = await context.connection.table(target);
  return [inputRows(context, schema), await writeSettings(context)];
}

async function pathInput(context: Context): Promise<string[]> {
  return array(await jsonInput(context), 'file paths').map((item) =>
    string(item, 'file path'),
  );
}

export function fromOptions(context: Context): Promise<readonly unknown[]> {
  return writeSettings(context).then((settings) => [settings]);
}

function propertyValues(input: unknown): Record<string, string> {
  return Object.fromEntries(
    Object.entries(object(input, 'properties')).map(([key, value]) => [
      key,
      string(value, 'property value'),
    ]),
  );
}

export const writeCommands: Commands = {
  create: {
    usage: 'TABLE --input SCHEMA [--format-version 1|2|3|4] [--options FILE]',
    description: 'Create a table from an Iceberg schema',
    options: ['input', 'options', 'format-version', 'location'],
    async run(context) {
      const { args, connection, output, signal } = context;
      const [target] = args.positions(1);
      const schema = await jsonInput(context);
      validateSchema(schema);
      const location = args.text('location');
      const settings = await args.options();
      const configured = settings.formatVersion;
      const requestedVersion = formatVersion(
        args.text('format-version') ??
          (configured === undefined ? undefined : String(configured)),
      );
      let created: unknown;
      if (isRestCatalog(connection.catalog)) {
        const { formatVersion: _, ...options } = settings;
        created = await connection.catalog.createTable(
          identifier(string(target, 'command argument')),
          {
            ...options,
            schema,
            ...(location !== undefined && { location }),
            properties: {
              ...(settings.properties !== undefined &&
                propertyValues(settings.properties)),
              ...(requestedVersion !== undefined && {
                'format-version': String(requestedVersion),
              }),
            },
          },
          { signal },
        );
      } else if (connection.catalog) {
        created = await invoke(connection.catalog, 'createTable', [
          identifier(string(target, 'command argument')),
          schema,
          {
            ...settings,
            formatVersion: requestedVersion,
            ...(location !== undefined && { location }),
          },
        ]);
      } else {
        if (location !== undefined) {
          invalid('Use the table directory as the target for local creation');
        }
        created = await LocalTable.create(
          string(target, 'command argument'),
          schema,
          {
            ...settings,
            ...(requestedVersion !== undefined && {
              formatVersion: requestedVersion,
            }),
          },
        );
      }
      await output.result(result(created));
    },
  },
  append: write(
    'append',
    'TABLE --input FILE [--input-format ndjson]',
    'Append rows from JSON or NDJSON',
    ingestOptions,
    0,
    rows,
  ),
  'append-files': write(
    'appendFiles',
    'TABLE --input FILE',
    'Register existing data files',
    ['input', 'branch', 'options'],
    0,
    fromInput,
  ),
  'append-manifests': write(
    'appendManifests',
    'TABLE --input FILE',
    'Append existing manifests from a JSON list',
    ['input', 'branch', 'options'],
    0,
    async (context) => [
      await pathInput(context),
      await writeSettings(context),
    ],
  ),
  'replace-partitions': write(
    'replacePartitions',
    'TABLE --input FILE',
    'Replace partitions with rows from JSON or NDJSON',
    ingestOptions,
    0,
    rows,
  ),
  'delete-where': write(
    'deleteWhere',
    'TABLE --where JSON',
    'Delete rows matching an Iceberg predicate',
    [...rowWriteOptions, 'where'],
    0,
    async (context) => [
      requirePredicate(context.args.json('where')),
      await writeSettings(context),
    ],
  ),
  'delete-positions': write(
    'deletePositions',
    'TABLE --input FILE',
    'Delete explicit file positions from a JSON list',
    [...rowWriteOptions, 'input'],
    0,
    fromInput,
  ),
  'delete-equal': write(
    'deleteEqual',
    'TABLE --columns NAME,... --input FILE',
    'Write equality deletes from key rows',
    [...ingestOptions, 'columns'],
    0,
    async (context) => [
      context.args.names('columns') ?? invalid('Pass --columns'),
      ...(await rows(context)),
    ],
  ),
  'update-where': write(
    'updateWhere',
    'TABLE --where JSON --input PATCH',
    'Update rows with a JSON patch, optionally using v4 column files',
    [...rowWriteOptions, 'where', 'input', 'column-files'],
    0,
    async (context) => {
      const where = requirePredicate(context.args.json('where'));
      const [target] = context.args.positions(1);
      const patch = await readJson(context);
      const { schema } = await context.connection.table(target);
      return [
        where,
        object(decodeRowValue(patch, schema), 'row patch'),
        {
          ...(await writeSettings(context)),
          ...(context.args.flag('column-files') && { columnFiles: true }),
        },
      ];
    },
  ),
  merge: write(
    'mergeInto',
    'TABLE --input FILE [--options FILE]',
    'Merge source rows using table identifiers or supplied merge keys',
    ingestOptions,
    0,
    rows,
  ),
  'overwrite-files': write(
    'overwriteFiles',
    'TABLE --where JSON --input FILE',
    'Replace data files matching a predicate with existing files',
    ['branch', 'options', 'where', 'input'],
    0,
    async (context) => [
      requirePredicate(context.args.json('where')),
      ...(await fromInput(context)),
    ],
  ),
  'row-delta': write(
    'rowDelta',
    'TABLE --input FILE',
    'Publish a data and delete file delta',
    ['branch', 'options', 'input'],
    0,
    fromInput,
  ),
  'rewrite-files': write(
    'rewriteFiles',
    'TABLE --input FILE',
    'Publish a content-preserving file replacement',
    ['branch', 'options', 'input'],
    0,
    fromInput,
  ),
  'remove-files': write(
    'removeFiles',
    'TABLE --input FILE',
    'Remove the data files listed in a JSON array',
    ['input', 'branch', 'options'],
    0,
    async (context) => [
      await pathInput(context),
      await writeSettings(context),
    ],
  ),
  'remove-dangling-deletes': write(
    'removeDanglingDeletes',
    'TABLE',
    'Remove delete files that no longer apply',
    ['branch', 'options'],
    0,
    fromOptions,
  ),
  'update-schema': write(
    'updateSchema',
    'TABLE --input SCHEMA',
    'Apply a new Iceberg schema',
    ['input'],
    0,
    async (context) => [
      object(await jsonInput(context), 'table schema'),
      { signal: context.signal },
    ],
  ),
  'update-partition-spec': write(
    'updatePartitionSpec',
    'TABLE --input FIELDS',
    'Evolve the default partition spec',
    ['input'],
    0,
    async (context) => [
      array(await jsonInput(context), 'partition fields'),
      { signal: context.signal },
    ],
  ),
  'update-sort-order': write(
    'updateSortOrder',
    'TABLE --input FIELDS',
    'Set the default sort order',
    ['input'],
    0,
    async (context) => [
      array(await jsonInput(context), 'sort fields'),
      { signal: context.signal },
    ],
  ),
  'update-location': write(
    'updateLocation',
    'TABLE LOCATION [--options FILE]',
    'Update the table location',
    ['options'],
    1,
    async (context, [next]) => [next, await writeSettings(context)],
  ),
  'set-properties': write(
    'updateProperties',
    'TABLE --input PROPERTIES',
    'Set table properties from a JSON object',
    ['input'],
    0,
    async (context) => [
      propertyValues(await jsonInput(context)), [], { signal: context.signal },
    ],
  ),
  'remove-properties': write(
    'updateProperties',
    'TABLE --properties NAME,...',
    'Remove the specified table properties',
    ['properties'],
    0,
    ({ args, signal }) => [
      {},
      args.names('properties') ?? invalid('Pass --properties'),
      { signal },
    ],
  ),
  upgrade: write(
    'upgrade',
    'TABLE 2|3|4',
    'Upgrade the Iceberg format version',
    [],
    1,
    ({ signal }, [requested]) => [
      updateVersion(string(requested, 'command argument')), { signal },
    ],
  ),
  'set-ref': write(
    'setRef',
    'TABLE NAME SNAPSHOT [--type branch|tag]',
    'Create or update a snapshot branch or tag',
    [
      'type', 'min-snapshots-to-keep', 'max-snapshot-age-ms',
      'max-ref-age-ms', 'options',
    ],
    2,
    async ({ args, signal }, [name, snapshot]) => [
      name,
      id(string(snapshot, 'command argument'), 'snapshot'),
      args.oneOf('type', ['branch', 'tag']) ?? 'branch',
      { ...(await args.options()), ...refRetention(args), signal },
    ],
  ),
  'remove-ref': write(
    'removeRef',
    'TABLE NAME',
    'Remove a snapshot reference',
    [],
    1,
    ({ signal }, items) => [...items, { signal }],
  ),
  'rename-branch': write(
    'renameBranch',
    'TABLE OLD NEW',
    'Rename a branch',
    [],
    2,
    ({ signal }, items) => [...items, { signal }],
  ),
  'fast-forward': write(
    'fastForwardBranch',
    'TABLE FROM TO',
    'Fast-forward a snapshot branch',
    ['options'],
    2,
    async (context, items) => [...items, await writeSettings(context)],
  ),
  'cherry-pick': write(
    'cherryPick',
    'TABLE SNAPSHOT',
    'Cherry-pick an eligible snapshot',
    ['options'],
    1,
    async (context, [snapshot]) => [
      id(string(snapshot, 'command argument'), 'snapshot'),
      await writeSettings(context),
    ],
  ),
  rollback: write(
    'rollback',
    'TABLE SNAPSHOT',
    'Roll the current snapshot back to an ancestor',
    [],
    1,
    ({ signal }, [snapshot]) => [
      id(string(snapshot, 'command argument'), 'snapshot'), { signal },
    ],
  ),
  'rollback-to-time': write(
    'rollbackToTime',
    'TABLE TIME',
    'Roll back to a snapshot before a timestamp',
    [],
    1,
    ({ signal }, [time]) => [
      timestamp(string(time, 'command argument')), { signal },
    ],
  ),
  'set-current-snapshot': write(
    'setCurrentSnapshot',
    'TABLE SNAPSHOT',
    'Change the current snapshot',
    [],
    1,
    ({ signal }, [snapshot]) => [
      id(string(snapshot, 'command argument'), 'snapshot'), { signal },
    ],
  ),
  'update-constraints': write(
    'updateConstraints',
    'TABLE --input EDITS',
    'Edit draft v4 constraints',
    ['input', 'options'],
    0,
    fromInput,
  ),
  'validate-constraints': write(
    'validateConstraints',
    'TABLE [--names NAME,...]',
    'Validate draft v4 constraints and record their status',
    ['branch', 'names', 'options'],
    0,
    async (context) => {
      const names = context.args.names('names');
      return [
        {
          ...(await writeSettings(context)),
          ...(names !== undefined && { names }),
        },
      ];
    },
  ),
  'add-stats-fields': write(
    'addStatsFields',
    'TABLE --input FIELDS',
    'Add statistics for derived fields',
    ['input'],
    0,
    async (context) => [array(await jsonInput(context), 'stats-only fields')],
  ),
};
