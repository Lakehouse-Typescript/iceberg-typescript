import {
  withRangeReadSignal,
  type BufferRangeFile,
} from '../../../io/files/file-io.js';
import { checkParquetHeader, readParquetFooter } from '../file/footer.js';
import { parquetLeadingRange } from '../pages/leading-marker.js';

export async function openLeadingParquet(
  ranges: BufferRangeFile,
  window: number,
  signal?: AbortSignal,
  maxFooterBytes?: number,
) {
  const file = withRangeReadSignal(ranges, signal);
  const entry = await readParquetFooter(
    file,
    undefined,
    window,
    false,
    false,
    maxFooterBytes,
  ).catch(async (error: unknown) => {
    signal?.throwIfAborted();
    checkParquetHeader(await file.read(0, 4));
    throw error;
  });
  return { entry, leading: parquetLeadingRange(ranges, signal) };
}

export type LeadingParquet = Awaited<ReturnType<typeof openLeadingParquet>>;
