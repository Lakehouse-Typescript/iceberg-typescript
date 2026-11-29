import { IcebergError } from '../../errors.js';
import { readAzureXml } from './xml.js';

interface ListedBlob {
  name: string;
  modified: string;
  etag: string;
  resourceType: string;
  encoded: boolean;
}

export function parseAzureFileList(source: string): {
  blobs: ListedBlob[];
  marker: string;
} {
  const blobs: ListedBlob[] = [];
  const list = 'EnumerationResults/Blobs';
  const item = list + '/Blob';
  let found = false;
  let blob: ListedBlob | undefined;
  let marker = '';
  readAzureXml(source, 'Azure Blob listing', {
    open(tags, attributes) {
      if (tags.length > 4) {
        return;
      }
      const path = tags.join('/');
      if (path === list) {
        found = true;
      }
      if (path === item) {
        blob = {
          name: '',
          modified: '',
          etag: '',
          resourceType: '',
          encoded: false,
        };
      }
      if (path === item + '/Name' && blob) {
        blob.encoded = attributes.get('Encoded') === 'true';
      }
    },
    text(tags, value) {
      if (tags.length > 5) {
        return;
      }
      switch (tags.join('/')) {
        case 'EnumerationResults/NextMarker':
          marker += value;
          break;
        case item + '/Name':
          if (blob) {
            blob.name += value;
          }
          break;
        case item + '/Properties/Last-Modified':
          if (blob) {
            blob.modified += value;
          }
          break;
        case item + '/Properties/Etag':
          if (blob) {
            blob.etag += value;
          }
          break;
        case item + '/Properties/ResourceType':
          if (blob) {
            blob.resourceType += value;
          }
          break;
      }
    },
    close(tags) {
      if (blob && tags.length === 3 && tags.join('/') === item) {
        if (blob.encoded) {
          blob.name = decodeURIComponent(blob.name);
        }
        blobs.push(blob);
        blob = undefined;
      }
    },
  });
  if (!found) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Azure returned an invalid file listing',
    );
  }
  return { blobs, marker };
}
