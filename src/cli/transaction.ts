import type {
  MetastoreTransaction,
} from '../catalog/sql/transactions/transaction.js';
import { array, object, string } from '../metadata/index.js';
import type { DeepReadonly, Schema } from '../metadata/index.js';
import type {
  RestMultiTableTransaction,
} from '../catalog/rest/transaction/types.js';
import { LocalTable } from '../table/local-table.js';
import { invalid } from './arguments.js';
import { isRestCatalog, identifier, invoke } from './connection.js';
import type { Commands } from './context.js';
import { decode, decodeRowValue, readJson } from './input.js';
import { result } from './result.js';
import { writeSettings } from './write.js';

const operations = new Set([
  'append',
  'appendFiles',
  'appendManifests',
  'replacePartitions',
  'deleteWhere',
  'deletePositions',
  'deleteEqual',
  'updateWhere',
  'mergeInto',
  'overwriteFiles',
  'rowDelta',
  'rewriteFiles',
  'removeFiles',
  'removeDanglingDeletes',
  'updateSchema',
  'updateProperties',
  'updatePartitionSpec',
  'updateSortOrder',
  'upgrade',
  'compact',
  'rewritePositionDeleteFiles',
  'rewriteManifests',
  'convertEqualityDeletes',
]);

function steps(input: unknown) {
  const values = array(input, 'transaction steps');
  if (values.length === 0) {
    invalid('Provide at least one transaction step');
  }
  return values.map((item) => {
    const step = object(item, 'transaction step');
    const operation = string(step.operation, 'transaction operation');
    if (!operations.has(operation)) {
      invalid(`Unsupported transaction operation ${operation}`);
    }
    return {
      operation,
      args: array(step.args ?? [], 'transaction arguments'),
    };
  });
}

async function stage(
  table: () => object,
  schema: () => DeepReadonly<Schema>,
  input: ReturnType<typeof steps>,
) {
  for (const { operation, args } of input) {
    const values = args.map((value, index) => {
      if (index === 1 && operation === 'updateWhere') {
        return decodeRowValue(value, schema());
      }
      if (
        (index === 0 && ['append', 'replacePartitions', 'mergeInto']
          .includes(operation)) ||
        (index === 1 && operation === 'deleteEqual')
      ) {
        const current = schema();
        return array(value, 'transaction rows')
          .map((row) => decodeRowValue(row, current));
      }
      return decode(value);
    });
    await invoke(table(), operation, values);
  }
}

export const transactionCommands: Commands = {
  transaction: {
    usage: '[TABLE] --input PLAN [--options FILE]',
    description: 'Publish an ordered set of writes atomically',
    options: ['input', 'options'],
    async run(context) {
      const { args, connection, output } = context;
      const [target] = args.positions(0, 1);
      const plan = await readJson(context);
      const settings = await writeSettings(context);
      const { catalog } = connection;
      if (target && !catalog) {
        const table = await connection.table(target);
        if (!(table instanceof LocalTable)) {
          invalid('A transaction needs a writable table');
        }
        const work = steps(plan);
        const committed = await table.transaction(
          (draft) => stage(() => draft.table, () => draft.table.schema, work),
          settings,
        );
        await output.result(result(committed));
        return;
      }
      if (target && isRestCatalog(catalog)) {
        const work = steps(plan);
        const committed = await catalog.transaction(
          identifier(target),
          (draft) => stage(() => draft, () => draft.table.schema, work),
          settings,
        );
        await output.result(result(committed));
        return;
      }
      const selected = connection.requireCatalog();
      const participants = target
        ? [{ id: identifier(target), work: steps(plan) }]
        : array(plan, 'transaction participants').map((input) => {
            const item = object(input, 'transaction participant');
            return {
              id: identifier(string(item.table, 'transaction table')),
              work: steps(item.steps),
            };
          });
      if (!participants.length) {
        invalid('Provide at least one transaction participant');
      }
      const committed = await invoke(selected, 'transaction', [
        participants.map(({ id }) => id),
        async (
          transaction: MetastoreTransaction | RestMultiTableTransaction,
        ) => {
          for (const { id, work } of participants) {
            const table = () => transaction.table(id);
            await stage(table, () => {
              const draft = table();
              return draft instanceof LocalTable
                ? draft.schema : draft.table.schema;
            }, work);
          }
        },
        settings,
      ]);
      if (!Array.isArray(committed)) {
        invalid('Catalog transaction must return committed tables');
      }
      await output.rows(committed.map(result));
    },
  },
};
