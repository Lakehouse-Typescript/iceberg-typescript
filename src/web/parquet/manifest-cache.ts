import type * as LocalCache from '../../scan/metadata/manifest-cache.js';

// Browser FileIO never registers a filesystem-backed manifest cache.
export const registerLocalScanManifestCache:
  typeof LocalCache.registerLocalScanManifestCache = () => {};
export const scanManifestCacheFor:
  typeof LocalCache.scanManifestCacheFor = () => undefined;

export const readSharedManifestList: typeof LocalCache.readSharedManifestList =
  async (io, path, decode, use) => {
    const bytes = await io.read(path);
    return use({ kind: 'list', value: decode(bytes), size: bytes.byteLength });
  };

export const readSharedManifest: typeof LocalCache.readSharedManifest =
  async (_manifest, _spec, _omitMetrics, read, decode) => {
    const bytes = await read();
    return {
      entries: [...decode(bytes)], length: bytes.byteLength, shared: false,
    };
  };

export const shareDecodedManifest: typeof LocalCache.shareDecodedManifest =
  (_manifest, _spec, _bytes, _omitMetrics, decode) => [...decode()];
