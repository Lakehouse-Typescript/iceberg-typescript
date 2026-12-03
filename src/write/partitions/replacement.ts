import { IcebergError } from '../../errors.js';
import type {
  ContentFileDescriptor, Partition,
} from '../../manifests/index.js';
import { indexSchema, singleTransformSource } from '../../metadata/index.js';
import { decodeSingleValue } from '../../metrics/index.js';
import { partitionKey, partitionParameter } from '../../values/index.js';
import {
  maxIntTruncateWidthWithoutOverflow, overflowedJavaIntTruncate,
} from '../../values/partition.js';
import type { PreparedAppend } from '../types.js';

export function replacementPartitionGuard(
  { schema, spec, files }: PreparedAppend,
) {
  let columns: ReturnType<typeof indexSchema> | undefined;
  const fields = spec.fields.flatMap((field) => {
    const parameter = partitionParameter(field.transform);
    if (parameter?.kind !== 'truncate' ||
      parameter.width <= maxIntTruncateWidthWithoutOverflow) {
      return [];
    }
    const sourceId = singleTransformSource(field);
    if ((columns ??= indexSchema(schema)).get(sourceId)?.type !== 'int') {
      return [];
    }
    const { width } = parameter;
    const first = 0x8000_0000 - width;
    const last = width - 1;
    // Java's overflowed remainder switches between the two values at most
    // once over this interval. Both come from the spec's zero partition.
    const aliases = new Set([
      overflowedJavaIntTruncate(first, width),
      overflowedJavaIntTruncate(last, width),
    ]);
    return [{ name: field.name, sourceId, first, last, aliases }];
  });
  if (!fields.length) {
    return;
  }

  const family = (partition: Partition): string => {
    const key = { ...partition };
    for (const { name, aliases } of fields) {
      const value = key[name];
      if (typeof value === 'number' && (value === 0 || aliases.has(value))) {
        key[name] = {};
      }
    }
    return partitionKey(key);
  };
  const targets = Map.groupBy(files.map(({ partition }) => partition), family);
  return {
    fields: new Set(fields.map(({ name }) => name)),
    check(file: ContentFileDescriptor): void {
      const matches = targets.get(family(file.partition));
      if (!matches) {
        return;
      }
      const ambiguous = new Set<string>();
      for (const { name, sourceId, aliases, first, last } of fields) {
        const value = file.partition[name];
        if (
          typeof value === 'number' && aliases.has(value) &&
          mayContainOverflow(file, sourceId, first, last)
        ) {
          ambiguous.add(name);
        }
      }
      if (ambiguous.size && matches.some((target) =>
        fields.every(({ name }) =>
          file.partition[name] === target[name] ||
          (target[name] === 0 && ambiguous.has(name)),
        ),
      )) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Ambiguous partition for replacement in ${file.path}`,
        );
      }
    },
  };
}

function mayContainOverflow(
  file: ContentFileDescriptor, id: number, first: number, last: number,
): boolean {
  const lower = file.lowerBounds?.get(id);
  const upper = file.upperBounds?.get(id);
  if (lower?.byteLength !== 4 || upper?.byteLength !== 4) {
    return true;
  }
  const minimum = decodeSingleValue('int', lower);
  const maximum = decodeSingleValue('int', upper);
  return minimum > maximum || (minimum <= last && maximum >= first);
}
