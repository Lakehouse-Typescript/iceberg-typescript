import type { Schema } from '../metadata/index.js';
import type { BoundPredicate } from '../predicate/index.js';
import { isDeepStrictEqual } from '../web/equality.js';
import type { ScanOptions } from './options.js';
import type { ScanSourceTask } from './planning.js';

let bindResidual: typeof import('../predicate/index.js').bindScanPredicate
  | undefined;

export function bindTaskResidual(
  task: ScanSourceTask,
  schema: Schema,
  options: ScanOptions<object>,
  restResiduals: boolean,
): BoundPredicate | Promise<BoundPredicate> | undefined {
  const { residual } = task;
  if (!residual || (!restResiduals &&
      isDeepStrictEqual(residual, options.where))) {
    return;
  }
  const bind = (binder: NonNullable<typeof bindResidual>) => binder(
    schema, residual, restResiduals, options.caseSensitive, options.functions,
  );
  if (bindResidual) {
    return bind(bindResidual);
  }
  return import('../predicate/index.js').then(({ bindScanPredicate }) =>
    bind(bindResidual = bindScanPredicate),
  );
}
