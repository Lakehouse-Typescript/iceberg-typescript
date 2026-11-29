import { intersectIntegerRanges, unionIntegerPoints } from './integers.js';
import type { BoundPredicate, ColumnValues, Evaluate } from './types.js';
import { combinedFieldIds } from './value-types.js';

function evaluateCompound<Input>(
  operands: readonly Evaluate<Input>[],
  and: boolean,
): Evaluate<Input> {
  const [left, right] = operands;
  if (operands.length === 2 && left && right) {
    return (input) => {
      // Evaluate both operands so an expression error is reported in input
      // order.
      const a = left(input);
      const b = right(input);
      return and ? a && b : a || b;
    };
  }
  return (input) => {
    let result = and;
    for (const operand of operands) {
      const match = operand(input);
      result = and ? result && match : result || match;
    }
    return result;
  };
}

function negateEvaluation<Input>(evaluate: Evaluate<Input>): Evaluate<Input> {
  return (input) => !evaluate(input);
}

export function bindCompound(
  operands: readonly BoundPredicate[],
  and: boolean,
): BoundPredicate {
  const integerRange = and ? intersectIntegerRanges(operands) : undefined;
  const integerMembership = and ? undefined : unionIntegerPoints(operands);
  return {
    fieldIds: combinedFieldIds(operands),
    ...(and && !integerRange && { conjuncts: operands }),
    ...(integerRange && { integerRange }),
    ...(integerMembership && { integerMembership }),
    variantFields: operands.flatMap((child) => child.variantFields ?? []),
    fullFieldIds: operands.flatMap((child) => [
      ...(child.fullFieldIds ?? child.fieldIds),
    ]),
    bloomFields: (negated) =>
      operands.flatMap((child) => child.bloomFields?.(negated) ?? []),
    evaluate: evaluateCompound(
      operands.map((operand) => operand.evaluate),
      and,
    ),
    bindColumns(bindPath) {
      const evaluators: Evaluate<ColumnValues>[] = [];
      for (const operand of operands) {
        const evaluate = operand.bindColumns?.(bindPath);
        if (!evaluate) {
          return;
        }
        evaluators.push(evaluate);
      }
      return evaluateCompound(evaluators, and);
    },
    mightMatch: (file, negated = false) =>
      and !== negated
        ? operands.every((child) => child.mightMatch(file, negated))
        : operands.some((child) => child.mightMatch(file, negated)),
    allMatch: (file, negated = false) =>
      and !== negated
        ? operands.every((child) => child.allMatch?.(file, negated))
        : operands.some((child) => child.allMatch?.(file, negated)),
    project: (spec, types, negated = false, canProjectAfterPromotion) => {
      const filters = operands.map((operand) =>
        operand.project(spec, types, negated, canProjectAfterPromotion),
      );
      return (values) =>
        and !== negated
          ? filters.every((filter) => filter(values))
          : filters.some((filter) => filter(values));
    },
  };
}

export function bindNegation(child: BoundPredicate): BoundPredicate {
  const membership = child.integerMembership;
  return {
    fieldIds: child.fieldIds,
    ...(membership && {
      integerMembership: { ...membership, negated: !membership.negated },
    }),
    ...(child.variantFields && { variantFields: child.variantFields }),
    ...(child.fullFieldIds && { fullFieldIds: child.fullFieldIds }),
    bloomFields: (negated) => child.bloomFields?.(!negated) ?? [],
    evaluate: negateEvaluation(child.evaluate),
    bindColumns(bindPath) {
      const evaluate = child.bindColumns?.(bindPath);
      if (evaluate) {
        return negateEvaluation(evaluate);
      }
    },
    mightMatch: (file, negated = false) => child.mightMatch(file, !negated),
    allMatch: (file, negated = false) =>
      child.allMatch?.(file, !negated) === true,
    project: (spec, types, negated, canProjectAfterPromotion) =>
      child.project(spec, types, !negated, canProjectAfterPromotion),
  };
}
