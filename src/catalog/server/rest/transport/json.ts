import { catalogError, getIcebergErrorCode } from '../../../errors.js';
import { parseIcebergJson } from '../../../../metadata/json.js';
import { isRecord } from '../../../../metadata/schema/values.js';

export function record(value: unknown, label: string): Record<string, unknown> {
  if (!isRecord(value)) {
    throw catalogError('INVALID_ARGUMENT', `Expected ${label} object`);
  }
  return value;
}

export async function readJson(
  request: Request,
  maxBytes: number,
): Promise<Record<string, unknown>> {
  if (!request.body) {
    throw catalogError('INVALID_ARGUMENT', 'Missing JSON request body');
  }
  const reader = request.body.getReader();
  const decoder = new TextDecoder();
  let bytes = 0;
  let source = '';
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        source += decoder.decode();
        break;
      }
      bytes += value.byteLength;
      if (bytes > maxBytes) {
        await reader.cancel();
        throw catalogError(
          'DATA_SIZE_LIMIT', 'REST request body exceeds the configured limit',
        );
      }
      source += decoder.decode(value, { stream: true });
    }
  } finally {
    reader.releaseLock();
  }
  try {
    return record(parseIcebergJson(source), 'request body');
  } catch (cause) {
    if (getIcebergErrorCode(cause)) {
      throw cause;
    }
    throw catalogError('INVALID_ARGUMENT', 'Malformed JSON request body', {
      cause,
    });
  }
}
