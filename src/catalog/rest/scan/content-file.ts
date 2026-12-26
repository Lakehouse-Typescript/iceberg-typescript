import { isDataFormat } from '../../../io/files/formats.js';
import { catalogError } from '../../errors.js';
import {
  FileContent,
  validateManifestContentFile,
  type ContentFileDescriptor,
} from '../../../manifests/model.js';
import {
  array, integer, object, string, type TableMetadata,
} from '../../../metadata/index.js';
import {
  legacyAbsoluteMetadataPath, legacyPathPrefix,
  resolveMetadataPath,
} from '../../../metadata/location.js';
import { scanColumnFiles } from './column-files.js';
import { scanPartitionReader } from './partition.js';
import type { RestScanFile } from './types.js';
import {
  averageValueSizes, bytes, metric, positiveLong,
} from './wire-values.js';

function scanFileEncoding(
  wire: Record<string, unknown>,
  data: boolean,
): Pick<ContentFileDescriptor, 'format' | 'content'> {
  const format = string(
    wire['file-format'],
    'scan file format',
  ).toUpperCase();
  const kind = string(wire.content, 'scan file content')
    .toLowerCase()
    .replaceAll('_', '-');
  let content: FileContent | undefined;
  if (kind === 'data') {
    content = FileContent.Data;
  } else if (kind === 'position-deletes') {
    content = FileContent.PositionDeletes;
  } else if (kind === 'equality-deletes') {
    content = FileContent.EqualityDeletes;
  } else {
    content = undefined;
  }
  if (content === undefined || data !== (content === FileContent.Data)) {
    throw catalogError('INVALID_RESPONSE', 'Invalid scan file content');
  }
  if (
    !isDataFormat(format) &&
    !(format === 'PUFFIN' && content === FileContent.PositionDeletes)
  ) {
    throw catalogError('INVALID_RESPONSE', 'Invalid scan file format');
  }
  return { format, content };
}

function scanFileDetails(
  file: ContentFileDescriptor,
  wire: Record<string, unknown>,
  fileLocation: (value: unknown, label: string) => string,
): void {
  if (wire['referenced-data-file'] != null) {
    file.referencedDataFile = fileLocation(
      wire['referenced-data-file'],
      'scan referenced data file',
    );
  }
  if (wire['key-metadata'] != null) {
    file.keyMetadata = bytes(wire['key-metadata'], 'scan key metadata');
  }
  if (wire['split-offsets'] != null) {
    file.splitOffsets = array(
      wire['split-offsets'],
      'scan split offsets',
    ).map((offset) => positiveLong(offset, 'scan split offset'));
  }
  if (file.content === FileContent.PositionDeletes) {
    file.sortOrderId = null;
  } else if (wire['sort-order-id'] != null) {
    file.sortOrderId = integer(wire['sort-order-id'], 'scan sort order');
  }
  if (wire['first-row-id'] != null) {
    file.firstRowId = positiveLong(wire['first-row-id'], 'scan first row ID');
  }
  if (wire['content-offset'] != null) {
    file.contentOffset = positiveLong(
      wire['content-offset'],
      'scan content offset',
    );
  }
  if (wire['content-size-in-bytes'] != null) {
    file.contentSize = positiveLong(
      wire['content-size-in-bytes'],
      'scan content size',
      1n,
    );
  }
}

export function scanContentReader(
  table: TableMetadata,
  relativePaths: boolean,
) {
  const readPartition = scanPartitionReader(table);
  return (value: unknown, data: boolean): RestScanFile => {
    const wire = object(value, 'scan content file');
    const { specId, partition } = readPartition(wire);
    const { format, content } = scanFileEncoding(wire, data);
    // Non-Puffin deletes in a draft snapshot come from legacy manifests.
    const legacyDelete =
      relativePaths && content !== FileContent.Data && format !== 'PUFFIN';
    const fileLocation = (value: unknown, label: string): string => {
      const path = string(value, label);
      if (!relativePaths) {
        return path;
      }
      // Legacy files may still have bare absolute paths, but a v4 REST plan
      // can also relativize their locations and referenced data paths.
      const location = legacyDelete
        ? legacyAbsoluteMetadataPath(path, legacyPathPrefix(table.location))
        : path;
      return resolveMetadataPath(table.location, location);
    };
    const path = fileLocation(wire['file-path'], 'scan file path');
    const columnFiles =
      relativePaths && data
        ? scanColumnFiles(wire['column-files'], table.location)
        : [];
    const baseMetrics = !columnFiles.length;
    const equalityIds =
      wire['equality-ids'] == null
        ? null
        : array(wire['equality-ids'], 'scan equality IDs').map((id) =>
            integer(id, 'scan equality ID'),
          );
    const file: ContentFileDescriptor = {
      path,
      format,
      content,
      partition,
      equalityIds,
      recordCount: positiveLong(wire['record-count'], 'scan record count'),
      fileSize: positiveLong(wire['file-size-in-bytes'], 'scan file size', 1n),
      columnSizes: metric(
        wire['column-sizes'],
        'scan column sizes',
        positiveLong,
      ),
      valueCounts: baseMetrics
        ? metric(wire['value-counts'], 'scan value counts', positiveLong)
        : null,
      nullCounts: baseMetrics
        ? metric(wire['null-value-counts'], 'scan null counts', positiveLong)
        : null,
      nanCounts: baseMetrics
        ? metric(wire['nan-value-counts'], 'scan NaN counts', positiveLong)
        : null,
      lowerBounds: baseMetrics
        ? metric(wire['lower-bounds'], 'scan lower bounds', bytes)
        : null,
      upperBounds: baseMetrics
        ? metric(wire['upper-bounds'], 'scan upper bounds', bytes)
        : null,
      ...(!baseMetrics && { columnFiles, tightStats: false }),
    };
    if (legacyDelete && content === FileContent.PositionDeletes) {
      file.legacyAbsolutePaths = legacyPathPrefix(table.location);
    }
    scanFileDetails(file, wire, fileLocation);
    validateManifestContentFile(
      file, table['format-version'], 'INVALID_RESPONSE',
    );
    const sizes = averageValueSizes(wire['content-stats']);
    return {
      file,
      specId,
      ...(sizes && { averageValueSizes: sizes }),
      ...(wire['data-sequence-number'] == null
        ? {}
        : {
            dataSequenceNumber: positiveLong(
              wire['data-sequence-number'],
              'scan sequence number',
            ),
          }),
    };
  };
}
