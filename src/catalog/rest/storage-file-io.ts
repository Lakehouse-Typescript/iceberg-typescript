import { catalogError } from '../errors.js';
import {
  checkedRangeReader, checksRangeSize, type CoreWritableFileIO,
} from '../../io/files/file-io.js';

type RemoteOperations = Omit<
  Required<Omit<CoreWritableFileIO, 'getFileVersion' | 'readBounded'>>,
  'createWriter'
> & Pick<CoreWritableFileIO, 'getFileVersion' | 'readBounded'>;

interface StorageBinding<Target> {
  io: RemoteOperations;
  createWriter(
    path: string,
    signal: AbortSignal | undefined,
    request: <T>(run: (target: Target) => Promise<T>) => Promise<T>,
  ): ReturnType<CoreWritableFileIO['createWriter']>;
}

interface RemoteFileIO<Binding, Target> {
  writerTarget(binding: Binding): Target;
  list(path: string): Promise<RemoteOperations>;
}

export function restStorageFileIO<
  Binding extends StorageBinding<Target>,
  Target,
>(
  local: CoreWritableFileIO,
  isRemote: (path: string) => boolean,
  use: <T>(
    path: string,
    operation: (binding: Binding) => Promise<T>,
  ) => Promise<T>,
  remote: RemoteFileIO<Binding, Target>,
): CoreWritableFileIO {
  return {
    read: (path, signal) =>
      isRemote(path)
        ? use(path, ({ io }) => io.read(path, signal))
        : local.read(path, signal),
    async getFileVersion(path, signal) {
      if (isRemote(path)) {
        return use(path, async ({ io }) =>
          io.getFileVersion?.call(io, path, signal),
        );
      }
      return local.getFileVersion?.(path, signal);
    },
    readRange: checkedRangeReader(
      (path, ...range) =>
        isRemote(path)
          ? use(path, ({ io }) => io.readRange(path, ...range))
          : local.readRange(path, ...range),
      (path) => isRemote(path) || checksRangeSize(local, path),
    ),
    size: (path, signal) =>
      isRemote(path)
        ? use(path, ({ io }) => io.size(path, signal))
        : local.size(path, signal),
    write: (path, bytes, signal) =>
      isRemote(path)
        ? use(path, ({ io }) => io.write(path, bytes, signal))
        : local.write(path, bytes, signal),
    async createWriter(path, signal) {
      return isRemote(path)
        ? use(path, (binding) =>
            binding.createWriter(path, signal, (request) =>
              use(path, (current) => request(remote.writerTarget(current))),
            ),
          )
        : local.createWriter(path, signal);
    },
    delete: (path) =>
      isRemote(path)
        ? use(path, ({ io }) => io.delete(path))
        : local.delete(path),
    async *listFiles(path, signal) {
      const io = isRemote(path) ? await remote.list(path) : local;
      yield* io.listFiles(path, signal);
    },
    async deleteFileIfUnchanged(file, signal) {
      if (isRemote(file.path)) {
        return use(file.path, ({ io }) =>
          io.deleteFileIfUnchanged(file, signal),
        );
      }
      if (!local.deleteFileIfUnchanged) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'Local File I/O does not support conditional deletion',
        );
      }
      return local.deleteFileIfUnchanged(file, signal);
    },
  };
}
