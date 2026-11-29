import type { Arguments, Command } from './arguments.js';
import type { Connection } from './connection.js';
import type { Output } from './output.js';

export interface Context {
  args: Arguments;
  connection: Connection;
  output: Output;
  signal: AbortSignal;
}

export type Commands = Readonly<Record<string, Command<Context>>>;
