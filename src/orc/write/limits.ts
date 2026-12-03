import { IcebergError } from '../../errors.js';
import { positiveLongProperty } from '../../metadata/schema/values.js';
import {
  defaultOrcDecodedStreamBytes, defaultOrcValueLimit,
} from '../read-limits.js';

export class OrcWriteLimitError extends IcebergError<'DATA_SIZE_LIMIT'> {
  constructor(message: string, options?: ErrorOptions) {
    super('DATA_SIZE_LIMIT', message, options);
  }
}

export class OrcFileTailLimitError extends OrcWriteLimitError {}

export function orcWriteStreamLimit(
  properties: Readonly<Record<string, string>>,
): number {
  const key = 'write.orc.max-stream-bytes';
  const text = properties[key];
  return text === undefined
    ? defaultOrcDecodedStreamBytes
    : Number(positiveLongProperty(text, key, BigInt(Number.MAX_SAFE_INTEGER)));
}

export function checkOrcWriteBytes(
  size: number,
  limit: number,
  resource: string,
): void {
  if (size > limit) {
    throw new OrcWriteLimitError(
      `${resource} exceeds the limit (${size} bytes, limit ${limit} bytes)`,
    );
  }
}

export function checkOrcWriteItems(size: number): void {
  if (size > defaultOrcValueLimit) {
    throw new OrcWriteLimitError(
      `ORC stripe column exceeds the limit of ${defaultOrcValueLimit} items`,
    );
  }
}
