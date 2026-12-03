export const sep = '/';

export function isAbsolute(path: string): boolean {
  return path.startsWith(sep);
}

function normalize(path: string, absolute: boolean): string {
  const segments: string[] = [];
  for (const segment of path.split(sep)) {
    if (!segment || segment === '.') {
      continue;
    }
    if (segment !== '..') {
      segments.push(segment);
    } else if (segments.length && segments.at(-1) !== '..') {
      segments.pop();
    } else if (!absolute) {
      segments.push(segment);
    }
  }
  return segments.join(sep);
}

export function join(...paths: string[]): string {
  let path = '';
  for (const part of paths) {
    if (typeof part !== 'string') {
      throw new TypeError('Expected a string path');
    }
    if (part) {
      path = path ? path + sep + part : part;
    }
  }
  const absolute = isAbsolute(path);
  const normalized = normalize(path, absolute);
  if (!normalized && absolute) {
    return sep;
  }
  return (absolute ? sep : '') + (normalized || '.') +
    (path.endsWith(sep) ? sep : '');
}

export function resolve(...paths: string[]): string {
  let path = '';
  for (let index = paths.length - 1; index >= 0; index--) {
    const part = paths[index];
    if (typeof part !== 'string') {
      throw new TypeError('Expected a string path');
    }
    if (part) {
      path = part + sep + path;
      if (isAbsolute(part)) {
        break;
      }
    }
  }
  // Relative browser paths are rooted at the virtual working directory.
  return sep + normalize(path, true);
}

export const posix = { resolve };
