import { IcebergError } from '../../errors.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

export const maxHttpReadBytes = 256 * bytesPerMebibyte;

export function httpReadTooLarge(): IcebergError<'INVALID_RESPONSE'> {
  return new IcebergError(
    'INVALID_RESPONSE', 'HTTP storage response exceeds 256 MiB',
  );
}

export interface HttpFileResponse {
  readonly status: number;
  readonly redirected?: boolean;
  header(name: string): string | undefined;
  read(length?: number): Promise<Uint8Array>;
  cancel(): void | Promise<void>;
}

export type HttpReadRequest = (
  url: URL,
  method: 'GET' | 'HEAD',
  range: string | undefined,
  signal: AbortSignal | undefined,
) => Promise<HttpFileResponse> | undefined;
