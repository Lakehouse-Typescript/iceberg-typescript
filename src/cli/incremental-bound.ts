import { id, invalid } from './arguments.js';

export function incrementalBound(
  value: string | undefined,
  name: 'from' | 'to',
): bigint | string | undefined {
  if (value === undefined) {
    return;
  }
  if (value.startsWith('tag:')) {
    const tag = value.slice('tag:'.length);
    if (!tag) {
      invalid(`--${name} needs a tag name after tag:`);
    }
    return tag;
  }
  if (/^[+-]?\d+$/.test(value)) {
    return id(value, `${name} snapshot`);
  }
  return value;
}
