import { requiredValue } from '../../required-value.js';
import type { ParquetPageLimits } from './limits.js';
import { parentPort } from 'node:worker_threads';
import { getIcebergErrorCode, IcebergError } from '../../errors.js';
import type { IcebergErrorCode } from '../../errors.js';
import { decodeFlatParquetRun } from './pages/index.js';
import type { FlatParquetRange } from './pages/index.js';
import { parquetCompressors } from './values/index.js';
import type { ColumnData } from '../types.js';

export type WorkerPage = Omit<ColumnData, 'columnData'> &
  Pick<Partial<ColumnData>, 'columnData'>;
export interface FlatParquetJob {
  bytes: ArrayBuffer;
  start: number;
  ranges: readonly FlatParquetRange[];
  packStrings: boolean;
  pageLimits?: ParquetPageLimits | undefined;
}

export type FlatParquetReply =
  | { ready: true }
  | { pages: WorkerPage[] }
  | { error: Error; icebergCode?: IcebergErrorCode };

const port = requiredValue(parentPort, "reader parentPort value");
port.postMessage({ ready: true } satisfies FlatParquetReply);
port.on('message', (job: FlatParquetJob) => {
  const { bytes, start, ranges, packStrings, pageLimits } = job;
  try {
    const pages: WorkerPage[] = [];
    const buffers = new Set<ArrayBuffer>();
    function transfer(view: ArrayBufferView | undefined): void {
      if (view?.buffer instanceof ArrayBuffer) {
        buffers.add(view.buffer);
      }
    }
    decodeFlatParquetRun(
      new Uint8Array(bytes),
      start,
      ranges,
      parquetCompressors,
      packStrings,
      (page) => {
        const {
          columnName,
          rowStart,
          rowEnd,
          packedUtf8,
          packedInt32,
          uniformBinary,
          structParentValidity,
        } = page;
        const position = {
          columnName,
          rowStart,
          rowEnd,
          ...(structParentValidity && { structParentValidity }),
        };
        transfer(structParentValidity);
        if (packedUtf8) {
          pages.push({ ...position, packedUtf8 });
          transfer(packedUtf8.data);
          transfer(packedUtf8.valueOffsets);
          transfer(packedUtf8.nullBitmap);
        } else if (packedInt32) {
          pages.push({ ...position, packedInt32 });
          transfer(packedInt32.intValues);
          transfer(packedInt32.nullBitmap);
        } else if (uniformBinary) {
          pages.push({ ...position, uniformBinary });
          transfer(uniformBinary.bytes);
        } else {
          const { columnData } = page;
          pages.push(page);
          if (ArrayBuffer.isView(columnData)) {
            transfer(columnData);
          }
        }
      },
      pageLimits,
    );
    port.postMessage({ pages } satisfies FlatParquetReply, [...buffers]);
  } catch (cause) {
    const error = cause instanceof Error
      ? cause
      : new IcebergError('INTERNAL_ERROR', 'Parquet worker failed');
    const icebergCode = getIcebergErrorCode(error);
    port.postMessage({
      error,
      ...(icebergCode !== undefined && { icebergCode }),
    } satisfies FlatParquetReply);
  }
});
