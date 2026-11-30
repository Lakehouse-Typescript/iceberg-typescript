import { bytesPerMebibyteBigInt } from '../units/bytes.js';

export const ENCRYPTION_KEY_ID = 'encryption.key-id';
export const GC_ENABLED = 'gc.enabled';
export const METADATA_COMPRESSION_CODEC = 'write.metadata.compression-codec';
export const WRITE_TARGET_FILE_SIZE = 'write.target-file-size-bytes';
export const DELETE_TARGET_FILE_SIZE = 'write.delete.target-file-size-bytes';
export const WRITE_FORMAT = 'write.format.default';
export const DELETE_FORMAT = 'write.delete.format.default';
export const METADATA_PATH = 'write.metadata.path';
export const DATA_PATH = 'write.data.path';
export const METRICS_DEFAULT = 'write.metadata.metrics.default';
export const MIN_MANIFESTS_TO_MERGE = 'commit.manifest.min-count-to-merge';
export const MANIFEST_MERGE_ENABLED = 'commit.manifest-merge.enabled';
export const MANIFEST_TARGET_SIZE = 'commit.manifest.target-size-bytes';
export const PARQUET_COMPRESSION_CODEC = 'write.parquet.compression-codec';

export const DEFAULT_WRITE_FORMAT = 'parquet';
export const DEFAULT_MIN_MANIFESTS_TO_MERGE = 100;
export const DEFAULT_MANIFEST_TARGET_SIZE = 8n * bytesPerMebibyteBigInt;
