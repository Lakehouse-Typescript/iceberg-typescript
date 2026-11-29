import type { Field } from '../metadata/index.js';
import { isDatePromotion, partitionParameter } from '../values/index.js';

export function partitionTypeChange(
  source: Field,
  target: Field,
  transform: string,
  specId: number,
): string | undefined {
  if (
    source.type === target.type ||
    ['year', 'month', 'day', 'void'].includes(transform) ||
    /^bucket\[0*1\]$/.test(transform)
  ) {
    return;
  }
  const parameter = partitionParameter(transform);
  if (!parameter) {
    return (
      'Cannot change the type of ' +
      source.name +
      ' used by unknown partition transform ' +
      transform
    );
  }
  // Truncation can wrap at INT_MIN if the width does not divide the int's lower
  // bound.
  const changesTruncate =
    source.type === 'int' &&
    target.type === 'long' &&
    parameter.kind === 'truncate' &&
    2 ** 31 % parameter.width !== 0;
  if (changesTruncate || isDatePromotion(source.type, target.type)) {
    return (
      'Cannot promote ' +
      source.name +
      ' to ' +
      target.type +
      ': ' +
      transform +
      ' changes partition values in spec ' +
      specId
    );
  }
}
