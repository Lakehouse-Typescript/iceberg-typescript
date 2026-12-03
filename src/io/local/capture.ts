import {
  close as closeDescriptor,
  constants,
  fstat,
  open as openDescriptor,
  read as readDescriptor,
} from 'node:fs';
import { literalHadoopPath } from '../locations/data-location.js';
import { localPath } from './path.js';
import { bytesPerKibibyteBigInt } from '../../units/bytes.js';
import { nanosecondsPerSecond } from '../../units/time.js';

const smallLocalReadLimit = 128n * bytesPerKibibyteBigInt;

type SmallFileIdentity = [
  device: bigint,
  inode: bigint,
  modifiedSeconds: bigint,
  modifiedNanos: bigint,
  changedSeconds: bigint,
  changedNanos: bigint,
];

export interface SmallLocalFile {
  path: string;
  bytes: Buffer;
  identity: SmallFileIdentity;
  fingerprint: string;
}

function smallLocalPath(location: string): string | undefined {
  const path = literalHadoopPath(location) ?? localPath(location);
  if (!path.includes('\0')) {
    return path;
  }
}

type LocalMetadataConsumer<Result> = (
  capture: SmallLocalFile | undefined,
) => Result | Promise<Result>;

function consumePortableLocalMetadata<Result>(
  location: string,
  previous: SmallLocalFile | undefined,
  use: LocalMetadataConsumer<Result>,
): Promise<Result> | undefined {
  const path = previous?.path ?? smallLocalPath(location);
  if (path === undefined) {
    return;
  }
  return new Promise<Result>((resolve, reject) => {
    function consume(file: SmallLocalFile | undefined): void {
      try {
        resolve(use(file));
      } catch (error) {
        reject(error);
      }
    }
    openDescriptor(
      path,
      constants.O_RDONLY | constants.O_NONBLOCK,
      (error, fd) => {
        if (error) {
          return consume(undefined);
        }
        const finish = (file?: SmallLocalFile) =>
          closeDescriptor(fd, (error) => consume(error ? undefined : file));
        fstat(fd, { bigint: true }, (error, stats) => {
          if (
            error ||
            !stats.isFile() ||
            stats.size <= 0n ||
            stats.size > smallLocalReadLimit
          ) {
            return finish();
          }
          const { dev, ino, size, mtimeNs, ctimeNs } = stats;
          const length = Number(size);
          if (previous && previous.bytes.length === length) {
            const [device, inode, mtime, nanos, ctime, changedNanos] =
              previous.identity;
            if (
              device === dev &&
              inode === ino &&
              mtime * nanosecondsPerSecond + nanos === mtimeNs &&
              ctime * nanosecondsPerSecond + changedNanos === ctimeNs
            ) {
              return finish(previous);
            }
          }
          const bytes = Buffer.allocUnsafeSlow(length);
          const readMore = (offset: number): void => {
            readDescriptor(
              fd,
              bytes,
              offset,
              length - offset,
              offset,
              (error, filled) => {
                if (error || !filled) {
                  return finish();
                }
                if (offset + filled < length) {
                  return readMore(offset + filled);
                }
                fstat(fd, { bigint: true }, (error, after) => {
                  if (
                    error ||
                    after.size !== size ||
                    after.mtimeNs !== mtimeNs ||
                    after.ctimeNs !== ctimeNs
                  ) {
                    return finish();
                  }
                  const identity: SmallFileIdentity = [
                    dev,
                    ino,
                    mtimeNs / nanosecondsPerSecond,
                    mtimeNs % nanosecondsPerSecond,
                    ctimeNs / nanosecondsPerSecond,
                    ctimeNs % nanosecondsPerSecond,
                  ];
                  finish({
                    path,
                    bytes,
                    identity,
                    fingerprint: `${dev}/${ino}/${size}/${mtimeNs}/${ctimeNs}`,
                  });
                });
              },
            );
          };
          readMore(0);
        });
      },
    );
  });
}

/**
 * Completes a recurring read for the original built-in reader with a portable
 * descriptor check.
 */
export function consumeLocalMetadata<Result>(
  location: string,
  previous: SmallLocalFile | undefined,
  recurring: boolean,
  use: LocalMetadataConsumer<Result>,
): Promise<Result> | undefined {
  if (recurring && !process.permission && !process.versions.deno) {
    return consumePortableLocalMetadata(location, previous, use);
  }
}
