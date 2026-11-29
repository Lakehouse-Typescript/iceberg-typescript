import type { WriteDefaultFunctionResolver } from '../predicate/index.js';

export type StatsFunctionResolver = (
  ...args: Parameters<WriteDefaultFunctionResolver>
) =>
  | (NonNullable<ReturnType<WriteDefaultFunctionResolver>> & {
      deterministic: true;
    })
  | undefined;
