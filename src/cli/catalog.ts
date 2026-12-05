import {
  parseFunctionDefinitionInput, parseFunctionImplementationInput,
} from '../function-metadata/parse.js';
import { array, object, string } from '../metadata/index.js';
import { invalid, positiveInt32 } from './arguments.js';
import type { Command } from './arguments.js';
import {
  isRestCatalog,
  identifier,
  invoke,
  location,
  nameParts,
} from './connection.js';
import type { Commands, Context } from './context.js';
import { jsonInput } from './input.js';
import { result } from './result.js';

type CatalogArguments = (
  context: Context,
  items: readonly string[],
) => readonly unknown[] | Promise<readonly unknown[]>;

function properties(input: unknown): Record<string, string> {
  return Object.fromEntries(
    Object.entries(object(input, 'catalog properties')).map(
      ([key, value]) => [key, string(value, 'property value')],
    ),
  );
}

function isRows(
  value: unknown,
): value is
  | AsyncIterable<unknown, unknown, unknown>
  | Iterable<unknown, unknown, unknown> {
  return (
    typeof value === 'object' &&
    value !== null &&
    (Symbol.iterator in value || Symbol.asyncIterator in value)
  );
}

function call(
  method: string,
  usage: string,
  description: string,
  count: number | readonly [minimum: number, maximum: number],
  values: CatalogArguments,
  options: readonly string[] = [],
  streams = false,
): Command<Context> {
  return {
    usage,
    description,
    options,
    async run(context) {
      const { args, connection, output } = context;
      const items = typeof count === 'number'
        ? args.positions(count)
        : args.positions(count[0], count[1]);
      const catalog = connection.requireCatalog();
      const outcome = await invoke(
        catalog,
        method,
        await values(context, items),
      );
      if (streams) {
        if (!isRows(outcome)) {
          invalid('Catalog response must provide a list');
        }
        await output.rows(outcome);
      } else {
        await output.result(result(outcome));
      }
    },
  };
}

function confirm({ args }: Context): void {
  if (!args.flag('yes')) {
    invalid('Pass --yes to confirm removal');
  }
}

function functionCatalog({ connection }: Context) {
  const catalog = connection.requireCatalog();
  if (isRestCatalog(catalog)) {
    invalid('SQL function mutations require a SQLite or PostgreSQL catalog');
  }
  return catalog;
}

function restSignalOptions({ connection, signal }: Context) {
  return isRestCatalog(connection.catalog) ? [{ signal }] : [];
}

const nameArgs: CatalogArguments = (context, [name]) => [
  nameParts(string(name, 'catalog name')),
  ...restSignalOptions(context),
];
const listArgs: CatalogArguments = (context, [namespace]) => {
  const parts = namespace === undefined ? [] : nameParts(namespace);
  const rest = isRestCatalog(context.connection.catalog);
  if (rest && !parts.length) {
    invalid('REST catalog object listings need a namespace');
  }
  return [
    parts,
    ...(rest ? [{ signal: context.signal }] : []),
  ];
};
const readIdentifierArgs: CatalogArguments = (context, [name]) => [
  identifier(string(name, 'catalog name')),
  ...restSignalOptions(context),
];
const renameArgs: CatalogArguments = (context, [name, next]) => [
  identifier(string(name, 'catalog name')),
  identifier(string(next, 'catalog name')),
  ...restSignalOptions(context),
];
const definitions: CatalogArguments = async (context, [name]) => [
  identifier(string(name, 'catalog name')),
  object(await jsonInput(context), 'definition'),
  ...restSignalOptions(context),
];
const registerArgs: CatalogArguments = (context, [name, path]) => [
  identifier(string(name, 'catalog name')),
  location(string(path, 'catalog name')),
  ...restSignalOptions(context),
];

function dropNamespace(context: Context, [name]: readonly string[]) {
  confirm(context);
  return [
    nameParts(string(name, 'catalog name')),
    ...restSignalOptions(context),
  ];
}

function dropView(context: Context, [name]: readonly string[]) {
  confirm(context);
  return [
    identifier(string(name, 'catalog name')),
    ...restSignalOptions(context),
  ];
}

export const catalogCommands: Commands = {
  'list-namespaces': {
    usage: '[PARENT]',
    description: 'List catalog namespaces',
    async run({ args, connection, output, signal }) {
      const [parent] = args.positions(0, 1);
      const catalog = connection.requireCatalog();
      const namespace = parent === undefined ? [] : nameParts(parent);
      const entries = await catalog.listNamespaces(namespace, { signal });
      await output.rows(entries);
    },
  },
  'list-tables': {
    usage: '[NAMESPACE]',
    description: 'List registered tables',
    async run({ args, connection, output, signal }) {
      const [namespace] = args.positions(0, 1);
      const parts = namespace === undefined ? [] : nameParts(namespace);
      const catalog = connection.requireCatalog();
      if (isRestCatalog(catalog)) {
        if (!parts.length) {
          invalid('REST catalog object listings need a namespace');
        }
        await output.rows(catalog.iterateTables(parts, { signal }));
      } else {
        const tables = await invoke(catalog, 'listTables', [parts]);
        if (!isRows(tables)) {
          invalid('Catalog response must provide a list');
        }
        await output.rows(tables);
      }
    },
  },
  'list-views': call(
    'listViews',
    '[NAMESPACE]',
    'List registered views',
    [0, 1],
    listArgs,
    [],
    true,
  ),
  'list-functions': call(
    'listFunctions',
    '[NAMESPACE]',
    'List registered SQL functions',
    [0, 1],
    listArgs,
    [],
    true,
  ),
  'namespace-info': call(
    'loadNamespace',
    'NAMESPACE',
    'Show namespace properties',
    1,
    nameArgs,
  ),
  'create-namespace': {
    usage: 'NAMESPACE [--input PROPERTIES]',
    description: 'Create a catalog namespace',
    options: ['input'],
    async run(context) {
      const [name] = context.args.positions(1);
      const namespace = nameParts(string(name, 'catalog name'));
      const catalog = context.connection.requireCatalog();
      const values = context.args.text('input') === undefined
        ? {}
        : properties(await jsonInput(context));
      const options = restSignalOptions(context);
      await invoke(catalog, 'createNamespace', [namespace, values, ...options]);
      const loaded = await invoke(catalog, 'loadNamespace', [
        namespace, ...options,
      ]);
      await context.output.result(result(loaded));
    },
  },
  'update-namespace': call(
    'updateNamespaceProperties',
    'NAMESPACE --input EDITS',
    'Set or remove namespace properties',
    1,
    async (context, [name]) => [
      nameParts(string(name, 'catalog name')),
      await jsonInput(context),
      ...restSignalOptions(context),
    ],
    ['input'],
  ),
  'drop-namespace': call(
    'dropNamespace',
    'NAMESPACE --yes',
    'Remove a catalog namespace',
    1,
    dropNamespace,
    ['yes'],
  ),
  'run-metadata-cleanup': call(
    'runMetadataCleanup',
    '[--options FILE]',
    'Run queued SQL metadata cleanup',
    0,
    async ({ args }) => [await args.options()],
    ['options'],
  ),
  'table-exists': call(
    'tableExists',
    'TABLE',
    'Check for a registered table',
    1,
    readIdentifierArgs,
  ),
  'register-table': call(
    'registerTable',
    'TABLE METADATA',
    'Register a table by metadata path',
    2,
    registerArgs,
  ),
  'rename-table': call(
    'renameTable',
    'TABLE NEW_TABLE',
    'Rename a registered table',
    2,
    renameArgs,
  ),
  'drop-table': call(
    'dropTable',
    'TABLE --yes [--purge]',
    'Drop a table registration and optionally purge its files',
    1,
    (context, [name]) => {
      confirm(context);
      const purge = context.args.flag('purge');
      return [
        identifier(string(name, 'catalog name')),
        { purge, signal: context.signal },
      ];
    },
    ['yes', 'purge'],
  ),
  'unregister-table': call(
    'unregisterTable',
    'TABLE --yes',
    'Unregister a REST catalog table through its advertised endpoint',
    1,
    (context, [name]) => {
      confirm(context);
      return [
        identifier(string(name, 'catalog name')),
        ...restSignalOptions(context),
      ];
    },
    ['yes'],
  ),
  'view-info': call(
    'loadView',
    'VIEW',
    'Read a catalog view definition',
    1,
    readIdentifierArgs,
  ),
  'create-view': call(
    'createView',
    'VIEW --input DEFINITION',
    'Create a SQL view',
    1,
    definitions,
    ['input'],
  ),
  'replace-view': call(
    'replaceView',
    'VIEW --input DEFINITION',
    'Replace a SQL view',
    1,
    definitions,
    ['input'],
  ),
  'register-view': call(
    'registerView',
    'VIEW METADATA',
    'Register a view by metadata path',
    2,
    registerArgs,
  ),
  'rename-view': call(
    'renameView',
    'VIEW NEW_VIEW',
    'Rename a registered view',
    2,
    renameArgs,
  ),
  'rollback-view': call(
    'rollbackView',
    'VIEW VERSION',
    'Select an earlier view version',
    2,
    (context, [name, version]) => [
      identifier(string(name, 'catalog name')),
      positiveInt32(string(version, 'command argument'), 'View version'),
      ...restSignalOptions(context),
    ],
  ),
  'drop-view': call(
    'dropView',
    'VIEW --yes',
    'Drop a registered view',
    1,
    dropView,
    ['yes'],
  ),
  'function-info': {
    usage: 'FUNCTION',
    description: 'Read catalog function metadata',
    async run({ args, connection, output, signal }) {
      const [name] = args.positions(1);
      const catalog = connection.requireCatalog();
      const id = identifier(name);
      const info = await invoke(
        catalog,
        'loadFunction',
        [id, ...(isRestCatalog(catalog) ? [{ signal }] : [])],
      );
      await output.result(info);
    },
  },
  'create-function': {
    usage: 'FUNCTION --input DEFINITIONS',
    description: 'Create a SQL function from a JSON array of overloads',
    options: ['input'],
    async run(context) {
      const [name] = context.args.positions(1);
      const catalog = functionCatalog(context);
      const input = await jsonInput(context);
      const overloads = array(input, 'function definitions').map(
        parseFunctionDefinitionInput,
      );
      await context.output.result(
        await invoke(catalog, 'createFunction', [
          identifier(name), overloads,
        ]),
      );
    },
  },
  'replace-function': {
    usage: 'FUNCTION SIGNATURE --input IMPLEMENTATION',
    description: 'Replace the implementation of a SQL function overload',
    options: ['input'],
    async run(context) {
      const [name, signature] = context.args.positions(2);
      const catalog = functionCatalog(context);
      const input = parseFunctionImplementationInput(await jsonInput(context));
      await context.output.result(
        await invoke(catalog, 'replaceFunction', [
          identifier(name), signature, input,
        ]),
      );
    },
  },
  'rollback-function': {
    usage: 'FUNCTION SIGNATURE VERSION',
    description: 'Select an earlier version of a SQL function overload',
    async run(context) {
      const [name, signature, version] = context.args.positions(3);
      const versionId = positiveInt32(version, 'Function version');
      await context.output.result(
        await invoke(functionCatalog(context), 'rollbackFunction', [
          identifier(name), signature, versionId,
        ]),
      );
    },
  },
};
