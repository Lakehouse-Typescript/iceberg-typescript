import { requiredValue } from '../../../required-value.js';
import { encryptedParquetMagic } from '../../format.js';
import { IcebergError } from '../../../errors.js';
import { openEncryptedRange, sameFileKeyMetadata }
  from '../../../encryption/index.js';
import { openRangeFile } from '../../../io/files/file-io.js';
import type { FileIO } from '../../../io/files/file-io.js';
import type { ContentFileDescriptor } from '../../../manifests/index.js';
import {
  openModularParquetFileReader,
  openParquetFileReader,
} from '../../index.js';
import type { ParquetFileReader } from '../../index.js';
import type { FileScanRange } from '../../../scan/planning/index.js';

async function openSplitReader(
  io: FileIO,
  file: ContentFileDescriptor,
  allowCtr?: boolean,
  maxFooterBytes?: number,
): Promise<ParquetFileReader | undefined> {
  const stored = await openRangeFile(io, file.path, file.fileSize);
  if (!stored) {
    return;
  }
  if (file.keyMetadata == null) {
    return openParquetFileReader(
      stored, undefined, undefined, false, maxFooterBytes,
    );
  }
  const magic = (await stored.read(0, 4)).toString('ascii');
  if (magic === encryptedParquetMagic) {
    return openModularParquetFileReader(
      stored,
      file.keyMetadata,
      file.path,
      allowCtr,
      maxFooterBytes,
    );
  }
  if (magic !== 'AGS1') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported encrypted Parquet footer mode for ${file.path}`,
    );
  }
  const plaintext = await openEncryptedRange(
    io,
    file.path,
    file.keyMetadata,
    file.fileSize,
  );
  return plaintext && openParquetFileReader(
    plaintext, undefined, undefined, false, maxFooterBytes,
  );
}

function sameParquetFile(
  left: ContentFileDescriptor,
  right: ContentFileDescriptor,
): boolean {
  return (
    left === right ||
    (left.fileSize === right.fileSize &&
      sameFileKeyMetadata(left.keyMetadata, right.keyMetadata))
  );
}

export function splitParquetReaders(
  io: FileIO,
  tasks: readonly { file: ContentFileDescriptor; range?: FileScanRange }[],
  allowCtr?: boolean,
  maxFooterBytes?: number,
):
  | ((
      file: ContentFileDescriptor,
    ) => Promise<ParquetFileReader | undefined> | undefined)
  | undefined {
  if (!io.readRange || !tasks.some((task) => task.range !== undefined)) {
    return;
  }
  const remaining = new Map<
    string, { file: ContentFileDescriptor; uses: number }
  >();
  for (const { file, range } of tasks) {
    if (
      !range ||
      file.format !== 'PARQUET' ||
      file.fileSize > BigInt(Number.MAX_SAFE_INTEGER)
    ) {
      continue;
    }
    const current = remaining.get(file.path);
    if (!current) {
      remaining.set(file.path, { file, uses: 1 });
    } else if (current.uses) {
      current.uses = sameParquetFile(current.file, file) ? current.uses + 1 : 0;
    }
  }
  for (const [path, item] of remaining) {
    if (item.uses < 2) {
      remaining.delete(path);
    }
  }
  if (!remaining.size) {
    return;
  }

  const opened = new Map<string, Promise<ParquetFileReader | undefined>>();
  const cacheLimit = 8;
  return (file) => {
    const item = remaining.get(file.path);
    if (!item) {
      return;
    }
    const cached = opened.get(file.path);
    opened.delete(file.path);
    if (--item.uses === 0) {
      remaining.delete(file.path);
      return cached;
    }
    const reader = cached ?? openSplitReader(
      io, file, allowCtr, maxFooterBytes,
    );
    const oldest = opened.keys().next();
    if (opened.size === cacheLimit) {
      opened.delete(requiredValue(
        oldest.value,
        "splitParquetReaders oldest.value value",
      ));
    }
    opened.set(file.path, reader);
    return reader;
  };
}
