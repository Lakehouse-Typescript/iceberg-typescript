import { requiredValue } from '../../../required-value.js';
import {
  LONG_MAX,
  positiveLongProperty,
} from '../../../metadata/schema/values.js';
import { IcebergError } from '../../../errors.js';
import type { SchemaElement, SchemaTree } from '../../types.js';
import {
  insertParquetBloomHash,
  parquetBloomHash,
} from '../../bloom-hash.js';
import { parquetBloomValue } from '../../read/encoding/bloom.js';
import type { ParquetWriter } from '../file-writer.js';
import { parquetFieldName, parquetSchemaPaths } from '../../layout.js';
import { encodeNestedValues } from '../column/nested-values.js';
import type { ParquetColumnData } from '../column/nested-values.js';
import { bytesPerMebibyte } from '../../../units/bytes.js';

const enabledPrefix = 'write.parquet.bloom-filter-enabled.column.';
const fppPrefix = 'write.parquet.bloom-filter-fpp.column.';
const ndvPrefix = 'write.parquet.bloom-filter-ndv.column.';
const maxBytesProperty = 'write.parquet.bloom-filter-max-bytes';
const adaptiveProperty = 'write.parquet.bloom-filter-adaptive-enabled';
const minBytes = 32;
const defaultMaxBytes = bytesPerMebibyte;
const formatMaxBytes = 128 * bytesPerMebibyte;

interface BloomColumn {
  path: SchemaTree[];
  fpp: number;
  ndv?: number;
}

function positiveInteger(
  text: string | undefined,
  property: string,
  max: bigint,
): number | undefined {
  if (text === undefined) {
    return;
  }
  return Number(positiveLongProperty(text, property, max));
}

function bloomColumn(
  path: SchemaTree[],
  name: string,
  properties: Readonly<Record<string, string>>,
): BloomColumn {
  const fppProperty = fppPrefix + name;
  const fpp = Number(properties[fppProperty] ?? '0.01');
  if (!(fpp > 0 && fpp < 1)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid property ${fppProperty}=${properties[fppProperty]}`,
    );
  }
  const ndvProperty = ndvPrefix + name;
  const ndv = positiveInteger(
    properties[ndvProperty],
    ndvProperty,
    LONG_MAX,
  );
  return { path, fpp, ...(ndv !== undefined && { ndv }) };
}

function buildBloom(
  element: SchemaElement,
  values: Iterable<unknown, unknown, unknown>,
  column: BloomColumn,
  max: number,
  adaptive: boolean,
): Uint32Array | undefined {
  const packedBoolean = element.type === 'BOOLEAN' &&
    values instanceof Uint8Array;
  const hashes = function* (): Iterable<bigint, void, unknown> {
    for (const value of values) {
      if (value != null) {
        yield parquetBloomHash(
          parquetBloomValue(element, packedBoolean ? value === 1 : value),
        );
      }
    }
  };
  const distinct =
    adaptive && column.ndv === undefined ? new Set(hashes()) : undefined;
  const ndv = column.ndv ?? distinct?.size;
  const minimum =
    ndv === undefined
      ? max
      : Math.max(
          minBytes,
          Math.ceil(-ndv / Math.log1p(-(column.fpp ** (1 / 8)))),
        );
  const bytes = Math.min(max, 2 ** Math.ceil(Math.log2(minimum)));
  const stream = distinct ?? hashes();
  let blocks: Uint32Array | undefined;
  for (const hash of stream) {
    blocks ??= new Uint32Array(bytes / 4);
    insertParquetBloomHash(blocks, hash);
  }
  return blocks;
}

export function configureParquetBlooms(
  writer: ParquetWriter,
  schema: SchemaElement[],
  columns: ParquetColumnData[],
  properties: Readonly<Record<string, string>>,
  first = 0,
): void {
  if (
    !Object.keys(properties).some(
      (key) =>
        key.startsWith(enabledPrefix) &&
        properties[key]?.toLowerCase() === 'true',
    )
  ) {
    return;
  }
  const firstGroup = writer.rowGroups[first];
  if (!firstGroup) {
    return;
  }
  const paths = parquetSchemaPaths(schema);
  const targets = new Map<string, BloomColumn>();
  const names = new Set<string>();
  for (const { meta_data: column } of firstGroup.columns) {
    const path = requiredValue(
      paths.get(JSON.stringify(column.path_in_schema)),
      "configureParquetBlooms lookup result",
    );
    const name = parquetFieldName(path);
    if (name === undefined) {
      continue;
    }
    if (properties[enabledPrefix + name]?.toLowerCase() !== 'true') {
      continue;
    }
    if (names.has(name)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Ambiguous Parquet Bloom column ${name}`,
      );
    }
    names.add(name);
    targets.set(
      JSON.stringify(column.path_in_schema),
      bloomColumn(path, name, properties),
    );
  }
  if (!targets.size) {
    return;
  }
  const configured =
    positiveInteger(
      properties[maxBytesProperty],
      maxBytesProperty,
      2147483647n,
    ) ?? defaultMaxBytes;
  if (configured < minBytes) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid property ${maxBytesProperty}=${configured}`,
    );
  }
  const max = 2 ** Math.floor(Math.log2(Math.min(configured, formatMaxBytes)));
  const adaptive = properties[adaptiveProperty]?.toLowerCase() === 'true';
  const data = new Map(columns.map((column) => [column.name, column.data]));
  const indexes = new Map(
    writer.pendingIndexes.map((index) => [index.chunk, index]),
  );
  let start = 0;
  for (const group of writer.rowGroups.slice(first)) {
    const end = start + Number(group.num_rows);
    for (const chunk of group.columns) {
      const path = chunk.meta_data.path_in_schema;
      const settings = targets.get(JSON.stringify(path));
      if (!settings) {
        continue;
      }
      const [root] = path;
      const rootValues = requiredValue(
        data.get(requiredValue(
        root,
        "configureParquetBlooms root value",
        )),
        "configureParquetBlooms lookup result",
      );
      const leaf = requiredValue(
        settings.path.at(-1),
        "configureParquetBlooms lookup result",
      );
      const index = requiredValue(
        indexes.get(chunk),
        "configureParquetBlooms lookup result",
      );
      const values = encodeNestedValues(
        settings.path,
        rootValues.slice(start, end),
      ).values;
      const filter = buildBloom(leaf.element, values, settings, max, adaptive);
      if (filter) {
        index.bloomFilter = filter;
      }
    }
    start = end;
  }
}
