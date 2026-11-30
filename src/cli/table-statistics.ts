import { selection, selectionOptions } from './arguments.js';
import type { Command } from './arguments.js';
import type { Context } from './context.js';

export const tableStatisticsCommand: Command<Context> = {
  usage: 'TABLE [--snapshot ID | --ref NAME | --as-of TIME] [--options FILE]',
  description: 'Read registered Puffin table statistics',
  options: [...selectionOptions, 'options'],
  async run({ args, connection, output, signal }) {
    const [target] = args.positions(1);
    const table = await connection.openTable(target);
    await output.result(
      await table.readTableStatistics({
        ...(await args.options()),
        ...selection(args),
        signal,
      }),
    );
  },
};
