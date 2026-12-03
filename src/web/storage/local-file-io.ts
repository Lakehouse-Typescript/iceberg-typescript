import type { FileIO, WritableFileIO } from '../../io/files/file-io.js';
import { createHttpFileIO } from '../../io/http/file-io.js';

export const localFileIO = createHttpFileIO();

export function isLocalFileIO(): false {
  return false;
}
export const isBuiltInLocalRead = isLocalFileIO;
export const isBuiltInLocalRangeRead = isLocalFileIO;

export function consumeLocalMetadata(): undefined {
  return undefined;
}

export function readMetadataArtifact(
  io: FileIO,
  location: string,
): Promise<Uint8Array> {
  return io.read(location);
}

export function writeMetadataArtifact(
  io: WritableFileIO,
  location: string,
  bytes: Uint8Array,
): Promise<void> {
  return io.write(location, bytes);
}
