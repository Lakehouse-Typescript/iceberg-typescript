import { stat } from 'node:fs/promises';
import { IcebergError } from '../../errors.js';
import { fileVersion } from '../../io/local/listing.js';
import { isMissingFile, readLocal } from '../../io/local/path.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';

async function version(path: string): Promise<string> {
  return readLocal(path, async (name) =>
    fileVersion(await stat(name, { bigint: true })),
  );
}

function changed(path: string): never {
  throw new IcebergError(
    'FILE_PRECONDITION_FAILED',
    `Imported file changed or disappeared before publication: ${path}`,
  );
}

export class LocalImports {
  private readonly versions = new Map<string, string>();

  get pending(): boolean {
    return this.versions.size > 0;
  }

  async capture(path: string): Promise<void> {
    if (!this.versions.has(path)) {
      this.versions.set(path, await version(path));
    }
  }

  async captureFile(file: ContentFileDescriptor): Promise<void> {
    await this.capture(file.path);
    if (file.deletionVector) {
      await this.capture(file.deletionVector.location);
    }
    for (const column of file.columnFiles ?? []) {
      await this.capture(column.location);
    }
  }

  merge(other: LocalImports): void {
    for (const [path, expected] of other.versions) {
      if (!this.versions.has(path)) {
        this.versions.set(path, expected);
      }
    }
  }

  async validate(signal?: AbortSignal): Promise<void> {
    for (const [path, expected] of this.versions) {
      signal?.throwIfAborted();
      try {
        if (await version(path) !== expected) {
          changed(path);
        }
      } catch (error) {
        if (isMissingFile(error)) {
          changed(path);
        }
        throw error;
      }
    }
  }
}
