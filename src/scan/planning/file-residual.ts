import { indexSchema } from '../../metadata/index.js';
import type { PartitionSpec, Schema } from '../../metadata/index.js';
import type { BoundPredicate, Predicate } from '../../predicate/index.js';
import { residualPlanningBinder } from '../../predicate/expression/binder.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import {
  identityPartitionValues,
  isDirectColumnPredicate,
  matchesIdentityPartition,
  partitionPredicatesMatch,
} from './file-match.js';
import type { FileScanTask, PlanOptions } from './plan-types.js';

type PartialPredicate = boolean | Predicate;
type PartitionContext = {
  spec: PartitionSpec;
  partition: ContentFileDescriptor['partition'];
  identity: ReadonlyMap<number, unknown>;
};
type Simplify = (context: PartitionContext) => PartialPredicate;

function residualEvaluator(
  schema: Schema,
  predicate: Predicate,
  changed: ReadonlySet<number>,
  bind: (expression: Predicate) => BoundPredicate,
): Simplify {
  const fields = indexSchema(schema);
  function simplify(expression: Predicate): Simplify {
    if (expression.op === 'and' || expression.op === 'or') {
      const and = expression.op === 'and';
      const children = expression.predicates.map(simplify);
      return (context) => {
        const predicates: Predicate[] = [];
        for (const child of children) {
          const result = child(context);
          if (result === !and) {
            return !and;
          }
          if (typeof result !== 'boolean') {
            predicates.push(result);
          }
        }
        if (!predicates.length) {
          return and;
        }
        return predicates.length === 1
          ? (predicates[0] ?? and)
          : { ...expression, predicates };
      };
    }
    if (expression.op === 'not') {
      const child = simplify(expression.predicate);
      return (context) => {
        const result = child(context);
        return typeof result === 'boolean'
          ? !result
          : { ...expression, predicate: result };
      };
    }
    const positive = bind(expression);
    const negative = bind({ op: 'not', predicate: expression });
    return ({ identity, spec, partition }) => {
      if (
        matchesIdentityPartition(positive, schema, identity, changed) ===
          true ||
        partitionPredicatesMatch(positive, spec, partition, fields, changed)
      ) {
        return true;
      }
      // Null is unknown. Prove false with the complement before simplifying
      // under NOT.
      if (
        matchesIdentityPartition(negative, schema, identity, changed) ===
          true ||
        partitionPredicatesMatch(negative, spec, partition, fields, changed)
      ) {
        return false;
      }
      return expression;
    };
  }
  return simplify(predicate);
}

export async function fileTaskResidual(
  schema: Schema,
  specs: readonly PartitionSpec[],
  changed: ReadonlySet<number>,
  options: PlanOptions,
  predicate: Predicate,
): Promise<(task: FileScanTask) => Predicate | undefined> {
  if (!isDirectColumnPredicate(predicate)) {
    return () => predicate;
  }
  const selectedBinder = residualPlanningBinder(predicate, options.functions);
  const bind = selectedBinder instanceof Promise
    ? await selectedBinder : selectedBinder;
  const bySpec = new Map(specs.map((spec) => [spec['spec-id'], spec]));
  const evaluate = residualEvaluator(schema, predicate, changed, (term) =>
    bind(schema, term, false, options.caseSensitive, options.functions),
  );
  return (task) => {
    const spec = bySpec.get(task.specId);
    if (!spec) {
      return predicate;
    }
    const result = evaluate({
      spec,
      partition: task.file.partition,
      identity: identityPartitionValues(spec, task.file.partition),
    });
    if (result === true) {
      return;
    }
    return typeof result === 'object' ? result : predicate;
  };
}
