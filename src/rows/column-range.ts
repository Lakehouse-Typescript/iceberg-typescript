/** Append column values, optionally skipping rows marked in a mask. */
export function appendColumnRange(
  target: unknown[],
  values: readonly unknown[] | Int32Array,
  start: number,
  end: number,
  excluded?: Uint8Array,
): void {
  if (excluded) {
    for (let index = start; index < end; index++) {
      if (!excluded[index - start]) {
        target.push(values[index]);
      }
    }
    return;
  }
  let destination = target.length;
  target.length += end - start;
  for (let index = start; index < end; index++) {
    target[destination++] = values[index];
  }
}
