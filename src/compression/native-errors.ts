export function isInvalidCompressedData(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }
  // Deno's Zstandard decoder reports the native error without a code.
  if (!('code' in error)) {
    return (
      error.message === 'Zstd decompress error: Unknown frame descriptor' ||
      error.message === 'Zstd decompress error: Data corruption detected' ||
      error.message === 'Zstd decompress error: Src size is incorrect'
    );
  }
  return (
    typeof error.code === 'string' &&
    /^(?:Z_DATA_ERROR|Z_BUF_ERROR|Z_NEED_DICT|ZSTD_error_|ERR__ERROR_)/u.test(
      error.code,
    )
  );
}
