import { fileURLToPath } from '../runtime/node-api.js';

export function localCleanupTarget(): undefined {
  return undefined;
}
export function localPath(location: string | URL): string {
  return typeof location === 'string' && !/^file:/i.test(location)
    ? location
    : fileURLToPath(location);
}

export { isMissingFile } from '../../io/files/file-error.js';
