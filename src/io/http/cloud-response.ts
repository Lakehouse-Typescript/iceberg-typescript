export interface CloudResponse {
  statusCode: number;
  headers: Readonly<Record<string, string | undefined>>;
  bytes(): Promise<Buffer>;
  discard(): Promise<void>;
  cancel(): void;
}

export interface CloudRequestOptions {
  method: string;
  path?: string | undefined;
  headers?: Record<string, string> | undefined;
  signal?: AbortSignal | undefined;
  bytes?: Uint8Array | undefined;
  downloadTimeoutMs?: number | undefined;
}
