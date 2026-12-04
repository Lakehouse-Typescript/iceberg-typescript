import {
  checkedRangeReader, checksRangeSize, observedSources,
  readSignalSource, scanRangeOpeners,
} from '../files/file-io.js';
import type { FileIO } from '../files/file-io.js';

type ReadObserver = (location: string, bytes: number) => void;

export function withReadObserver(io: FileIO, observe?: ReadObserver): FileIO {
  if (!observe) {
    return io;
  }
  const report = async <T extends Uint8Array>(
    path: string, reading: Promise<T>,
  ): Promise<T> => {
    const bytes = await reading;
    observe(path, bytes.byteLength);
    return bytes;
  };
  const { readRange, size, getFileVersion } = io;
  const scoped: FileIO = {
    read: (location, signal) => report(location, io.read(location, signal)),
    ...(size && { size: size.bind(io) }),
    ...(getFileVersion && {
      getFileVersion: getFileVersion.bind(io),
    }),
    ...(readRange && {
      readRange: checkedRangeReader(
        (path, offset, length, expected, signal) => report(
          path, readRange.call(io, path, offset, length, expected, signal),
        ),
        (path) => checksRangeSize(io, path),
      ),
    }),
  };
  observedSources.set(scoped, readSignalSource(io));
  const open = scanRangeOpeners.get(io);
  if (open) {
    scanRangeOpeners.set(scoped, async (path, size, signal) => {
      const file = await open(path, size, signal);
      if (!file) {
        return;
      }
      return {
        ...file,
        read: (...range) => report(path, file.read(...range)),
        close: () => file.close(),
      };
    });
  }
  return scoped;
}
