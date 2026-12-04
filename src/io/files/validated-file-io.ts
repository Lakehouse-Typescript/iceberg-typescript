import type { FileIO } from './file-io.js';
import {
  checkedRangeReader,
  checksRangeSize,
  observedSources,
  readBudgets,
  readSignalSource,
  scanRangeOpeners,
} from './file-io.js';

export function withReadPathValidation(
  io: FileIO,
  validate: (location: string) => void,
): FileIO {
  const { readRange, size, listFiles, getFileVersion } = io;
  const validated: FileIO = {
    read(location, signal) {
      validate(location);
      return io.read(location, signal);
    },
    ...(getFileVersion && {
      getFileVersion(location, signal) {
        validate(location);
        return getFileVersion.call(io, location, signal);
      },
    }),
    ...(readRange && {
      readRange: checkedRangeReader(
        (location, offset, length, expectedSize, signal) => {
          validate(location);
          return readRange.call(
            io, location, offset, length, expectedSize, signal,
          );
        },
        (location) => checksRangeSize(io, location),
      ),
    }),
    ...(size && {
      size(location, signal) {
        validate(location);
        return size.call(io, location, signal);
      },
    }),
    ...(listFiles && {
      listFiles(directory, signal) {
        validate(directory);
        return listFiles.call(io, directory, signal);
      },
    }),
  };
  const budget = readBudgets.get(io);
  if (budget) {
    readBudgets.set(validated, {
      budget: budget.budget,
      read: (location, expectedSize, signal) => {
        validate(location);
        return budget.read(location, expectedSize, signal);
      },
    });
  }
  const openRange = scanRangeOpeners.get(io);
  if (openRange) {
    scanRangeOpeners.set(validated, (location, expectedSize, signal) => {
      validate(location);
      return openRange(location, expectedSize, signal);
    });
  }
  observedSources.set(validated, readSignalSource(io));
  return validated;
}
