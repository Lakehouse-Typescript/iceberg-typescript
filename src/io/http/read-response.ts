import { IcebergError } from '../../errors.js';

export const maxHttpReadBytes = 256 * 1024 * 1024;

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
