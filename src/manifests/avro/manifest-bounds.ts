import type {
  AvroHeader,
  AvroRecordDecoder,
} from '../../avro/container/index.js';
import { readAvroCollection } from '../../avro/records/datum.js';
import type { AvroCursor } from '../../avro/records/datum.js';
import type {
  AvroField,
  AvroNode,
  AvroSchema,
} from '../../avro/schema/index.js';
import { isArray } from '../../metadata/schema/values.js';
import { isDataFormat } from '../../io/files/formats.js';
import { integerBoundsExclude } from '../../metrics/integer-bounds.js';
import type { IntegerRange } from '../../predicate/expression/types.js';
import { EntryStatus, FileContent, manifestField, manifestMetricFields }
  from '../wire.js';
import { invalidIntBound, probeMetricArray } from './file-metrics.js';

type Check = (cursor: AvroCursor) => boolean;
type EntryCheck = (
  cursor: AvroCursor, range: IntegerRange, inherit?: (rows: bigint) => void,
) => boolean;

interface FileProbe {
  minimum: number | undefined;
  maximum: number | undefined;
  hasRowId: boolean;
  rows: bigint | undefined;
}

type CheckedRecord = AvroNode & { fields: AvroField[] };

function isCheckedRecord(schema: AvroSchema): schema is CheckedRecord {
  return typeof schema === 'object' && schema !== null &&
    !Array.isArray(schema) && schema.type === 'record' &&
    Array.isArray(schema.fields);
}

function checkedRecord(
  schema: AvroSchema | undefined,
): CheckedRecord | undefined {
  if (schema && isCheckedRecord(schema)) {
    return schema;
  }
}

function checkedFields(
  record: CheckedRecord, bind: (field: AvroField) => Check | undefined,
  required: readonly number[],
): Check | undefined {
  const ids = new Set<number>();
  const checks: Check[] = [];
  for (const field of record.fields) {
    const id = field['field-id'];
    const check = bind(field);
    if (id === undefined || ids.has(id) || !check) {
      return;
    }
    ids.add(id);
    checks.push(check);
  }
  if (required.every((id) => ids.has(id))) {
    return (cursor) => {
      for (const check of checks) {
        if (!check(cursor)) {
          return false;
        }
      }
      return true;
    };
  }
}

function nullable(
  type: AvroSchema, check: (type: AvroSchema) => Check | undefined,
): Check | undefined {
  if (!isArray(type)) {
    return check(type);
  }
  const nullIndex = type.indexOf('null');
  if (type.length !== 2 || nullIndex === -1) {
    return;
  }
  const realIndex = 1 - nullIndex;
  const real = type[realIndex];
  const read = real && check(real);
  if (read) {
    return (cursor) => {
      const index = cursor.readLong();
      return index === nullIndex ||
        (index === realIndex && read(cursor));
    };
  }
}

const nonnegativeLong: Check = (cursor) => {
  const first = cursor.buf[cursor.offset];
  cursor.skipLong();
  return first !== undefined && (first & 1) === 0;
};
const skipLong: Check = (cursor) => { cursor.skipLong(); return true; };
const skipBytes: Check = (cursor) => { cursor.skipBytes(); return true; };
const skipInt: Check = (cursor) => { cursor.int(); return true; };

function checkedArray(
  type: AvroSchema, item: 'int' | 'long',
): Check | undefined {
  if (typeof type !== 'string' && !isArray(type) && type.type === 'array' &&
      type.items === item) {
    const read = item === 'int' ? skipInt : nonnegativeLong;
    return (cursor) => {
      let valid = true;
      readAvroCollection(cursor, () => {
        valid = read(cursor) && valid;
      });
      return valid;
    };
  }
}

function fileCheck(
  file: AvroNode,
  field: AvroField,
  fieldId: number,
  lineage: boolean,
  probe: FileProbe,
): Check | undefined {
  const { type, 'field-id': id } = field;
  const ids = manifestField;
  switch (id) {
    case ids.content:
      return type === 'int'
        ? (cursor) => cursor.int() === FileContent.Data : undefined;
    case ids.filePath:
      return type === 'string' ? skipBytes : undefined;
    case ids.fileFormat:
      return type === 'string'
        ? (cursor) => isDataFormat(cursor.readString()) : undefined;
    case ids.partition:
      return checkedRecord(type)?.fields.length === 0 ? () => true : undefined;
    case ids.recordCount:
      if (type === 'long' && lineage) {
        return (cursor) => {
          probe.rows = cursor.long();
          return probe.rows >= 0n;
        };
      }
      return type === 'long' ? nonnegativeLong : undefined;
    case ids.fileSize:
      return type === 'long' ? nonnegativeLong : undefined;
    case ids.firstRowId:
      return nullable(type, (branch) => branch === 'long' ? (cursor) => {
        probe.hasRowId = true;
        return nonnegativeLong(cursor);
      } : undefined);
    case ids.contentOffset:
    case ids.contentSize:
      return nullable(type, (branch) =>
        branch === 'long' ? skipLong : undefined,
      );
    case ids.sortOrderId:
      return nullable(type, (branch) => branch === 'int' ? skipInt : undefined);
    case ids.keyMetadata:
    case ids.referencedDataFile:
      return nullable(type, (branch) =>
        branch === (id === ids.keyMetadata ? 'bytes' : 'string')
          ? skipBytes : undefined,
      );
    case ids.splitOffsets:
    case ids.equalityIds:
      return nullable(type, (branch) =>
        checkedArray(branch, id === ids.splitOffsets ? 'long' : 'int'),
      );
  }
  return metricCheck(file, field, fieldId, probe);
}

function metricCheck(
  file: AvroNode,
  { type, 'field-id': id }: AvroField,
  fieldId: number,
  probe: FileProbe,
): Check | undefined {
  const metric = manifestMetricFields.find((field) => field[2] === id);
  const read = metric && probeMetricArray(file, metric, fieldId);
  if (metric && read) {
    const side = metric[0] === 'lowerBounds' ? 'minimum' : 'maximum';
    return nullable(type, () => (cursor) => {
      const bound = read(cursor);
      if (bound === invalidIntBound) {
        return false;
      }
      if (typeof bound === 'number') {
        probe[side] = bound;
      }
      return true;
    });
  }
}

function bindEntryCheck(
  schema: AvroSchema, fieldId: number, lineage: boolean,
): EntryCheck | undefined {
  const entry = checkedRecord(schema);
  if (!entry) {
    return;
  }
  const ids = manifestField;
  const probe: FileProbe = {
    minimum: undefined, maximum: undefined, hasRowId: false, rows: undefined,
  };
  const read = checkedFields(entry, ({ type, 'field-id': id }) => {
    switch (id) {
      case ids.status:
        return type === 'int' ? (cursor) => {
          const status = cursor.int();
          return status === EntryStatus.Added ||
            status === EntryStatus.Existing;
        } : undefined;
      case ids.snapshotId:
      case ids.sequenceNumber:
      case ids.fileSequenceNumber: {
        const check = id === ids.snapshotId ? skipLong : nonnegativeLong;
        return nullable(type, (branch) =>
          branch === 'long' ? check : undefined,
        );
      }
      case ids.dataFile: {
        const file = checkedRecord(type);
        return file && checkedFields(
          file, (field) => fileCheck(file, field, fieldId, lineage, probe),
          [
            ids.filePath, ids.fileFormat, ids.partition, ids.recordCount,
            ids.fileSize,
          ],
        );
      }
    }
  }, [ids.status, ids.dataFile]);
  if (read) {
    return (cursor, range, inherit) => {
      probe.minimum = undefined;
      probe.maximum = undefined;
      probe.hasRowId = false;
      probe.rows = undefined;
      if (!read(cursor) ||
          !integerBoundsExclude(probe.minimum, probe.maximum, range)) {
        return false;
      }
      const rows = probe.rows;
      if (inherit && rows !== undefined && !probe.hasRowId) {
        inherit(rows);
      }
      return true;
    };
  }
}

const entryChecks = new WeakMap<
  Exclude<AvroSchema, string>,
  { id: number; lineage: boolean; check?: EntryCheck }
>();

// Excluded v3 entries still consume the IDs they inherit from the manifest.
export function filterManifestBounds(
  header: AvroHeader,
  decoder: AvroRecordDecoder | undefined,
  range: IntegerRange,
  onSkipped: (() => void) | undefined,
  inherit?: (rows: bigint) => void,
): AvroRecordDecoder | undefined {
  const version = header.metadata['format-version']?.toString('utf8');
  const lineage = inherit !== undefined;
  const { schema } = header;
  if (typeof schema === 'string' ||
      (version !== '3' && (version !== '2' || lineage))) {
    return decoder;
  }
  let cached = entryChecks.get(schema);
  if (cached?.id !== range.id || cached.lineage !== lineage) {
    const check = bindEntryCheck(schema, range.id, lineage);
    cached = { id: range.id, lineage, ...(check && { check }) };
    entryChecks.set(schema, cached);
  }
  const check = cached.check;
  if (!check) {
    return decoder;
  }
  const type = decoder?.type ?? header.type;
  let kept = 0;
  let pause = 0;
  return {
    type,
    resolver: type.createFilteringReader((cursor) => {
      if (pause > 0) {
        pause--;
        return false;
      }
      if (!check(cursor, range, inherit)) {
        // Avoid decoding the wire twice deep into a run of matching files.
        if (++kept === 8) {
          kept = 0;
          pause = 64;
        }
        return false;
      }
      kept = 0;
      onSkipped?.();
      return true;
    }, decoder?.resolver),
  };
}
