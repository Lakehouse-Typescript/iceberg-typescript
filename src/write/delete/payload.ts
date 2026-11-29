import { IcebergError } from '../../errors.js';
import { isDeepStrictEqual } from 'node:util';
import { columnPath, includePath } from '../../metadata/fields.js';
import type { ColumnReference } from '../../metadata/fields.js';
import { indexSchema, object, schemaFor } from '../../metadata/index.js';
import type { Field, Schema, TableMetadata } from '../../metadata/index.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import { withReadSignal } from '../../io/file-io.js';
import type { FileIO } from '../../io/file-io.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { StoredFieldPath } from '../../io/read-projection.js';
import type { OrcKeyOptions } from '../../orc/read/encryption.js';
import { orcPrivateFields, orcTablePolicy }
  from '../../orc/table-encryption.js';
import {
  POSITION_DELETE_ROW_ID,
  positionDeleteSchema,
  positionSchema,
} from '../../scan/deletes.js';
import { readRows } from '../../io/read-data-file.js';

import type { ReadRowField } from '../../rows/index.js';

export interface PositionDeletePayload {
  fields: Field[];
  rows: ReadonlyMap<string, ReadonlyMap<bigint, Record<string, unknown>>>;
}
interface PositionDeleteRecord {
  path: string;
  position: bigint;
  payload: Record<string, unknown> | undefined;
}

export type PositionPayloadRows = Map<
  string,
  Map<bigint, Record<string, unknown>>
>;

export function addPositionPayload(
  rows: PositionPayloadRows,
  path: string,
  position: bigint,
  payload: Record<string, unknown>,
): void {
  const values = rows.get(path) ?? new Map<bigint, Record<string, unknown>>();
  const previous = values.get(position);
  if (previous && !isDeepStrictEqual(previous, payload)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Conflicting payloads for position ${position} in ${path}`,
    );
  }
  values.set(position, payload);
  rows.set(path, values);
}

export function deletePayloadFields(
  schema: Schema,
  columns: readonly ColumnReference[],
  fields: Field[] = [],
): Field[] {
  if (!columns.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Choose at least one delete payload column',
    );
  }
  for (const column of columns) {
    const path = columnPath(schema.fields, column);
    if (!path) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown delete payload column ${String(column)}`,
      );
    }
    fields = includePath(fields, path);
  }
  return fields;
}

export function assertUnprotectedDeleteFields(
  table: TableMetadata,
  fields: Field[],
): void {
  const policy = orcTablePolicy(table);
  if (!policy) {
    return;
  }
  const privateFields = orcPrivateFields(schemaFor(table), policy.keys);
  const roots = new Set(policy.keys.map((key) => key.fieldId));
  for (const { id, name, type } of indexSchema(
    { type: 'struct', 'schema-id': 0, fields },
    true,
  ).values()) {
    // A projected struct can contain only public siblings of a protected
    // column.
    if (
      !privateFields.has(id) ||
      (typeof type !== 'string' && type.type === 'struct' && !roots.has(id))
    ) {
      continue;
    }
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Cannot write protected ORC column ${name} (ID ${id}) in a delete file`,
    );
  }
}

export function projectDeletePayload(
  fields: readonly Field[],
  input: unknown,
  read: ReadRowField = (row, name) =>
    Object.hasOwn(row, name) ? row[name] : undefined,
): Record<string, unknown> {
  const row = object(input, 'delete payload');
  return Object.fromEntries(
    fields.map((field) => {
      const value = read(row, field.name);
      if (value === undefined || (value === null && field.required)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Missing delete payload value ${field.name}`,
        );
      }
      const type = field.type;
      return [
        field.name,
        value !== null && typeof type !== 'string' && type.type === 'struct'
          ? projectDeletePayload(type.fields, value, read)
          : value,
      ];
    }),
  );
}

function storedPayloadFields(
  table: TableMetadata,
  childIds: (path: readonly number[]) => readonly number[],
  location: string,
  embeddedSchema: Schema | undefined,
  storedFieldPath: StoredFieldPath,
): Field[] {
  const schema = schemaFor(table);
  const retained = [
    ...(embeddedSchema ? [embeddedSchema] : []),
    schema,
    ...(table.schemas ?? []).toReversed(),
  ];
  function physicalPath(
    path: readonly number[],
    id: number,
  ): Field[] | undefined {
    if (path.includes(id)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Duplicate payload field ID ${id} in ${location}`,
      );
    }
    const next = [...path, id];
    const leaf = storedFieldPath(id);
    if (leaf && next.every((member, i) => leaf[i]?.id === member)) {
      return leaf;
    }
    for (const child of childIds(next)) {
      const nested = physicalPath(next, child);
      if (nested) {
        return nested;
      }
    }
  }
  const project = (
    schemas: readonly Field[][],
    path: readonly number[],
  ): Field[] => {
    let fields: Field[] = [];
    for (const id of childIds(path)) {
      const candidates = schemas.flatMap((schema) => {
        const field = schema.find((field) => field.id === id);
        return field ? [field] : [];
      });
      const field = candidates[0] ?? physicalPath(path, id)?.[path.length];
      if (!field) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Missing historical schema for payload field ID ${id} in ${location}`,
        );
      }
      const type = field.type;
      const children = candidates.flatMap(({ type }) =>
        typeof type !== 'string' && type.type === 'struct' ? [type.fields] : [],
      );
      fields = includePath(fields, [
        typeof type !== 'string' && type.type === 'struct'
          ? {
              ...field,
              type: { ...type, fields: project(children, [...path, id]) },
            }
          : field,
      ]);
    }
    if (!fields.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Empty stored position delete payload in ${location}`,
      );
    }
    return fields;
  };
  return project(
    retained.map((item) => item.fields),
    [POSITION_DELETE_ROW_ID],
  );
}

export function positionDeleteRecordReader(
  io: FileIO,
  file: ContentFileDescriptor,
  table: TableMetadata,
  {
    encryption, orc, embeddedSchema, signal, validateImport = false,
  }: {
    encryption?: EncryptionOptions | undefined;
    orc?: OrcKeyOptions | undefined;
    embeddedSchema?: Schema | undefined;
    signal?: AbortSignal | undefined;
    validateImport?: boolean;
  } = {},
) {
  let fields: Field[] | undefined;
  let children: ((path: readonly number[]) => readonly number[]) | undefined;
  const rows = readRows(
    withReadSignal(io, signal),
    file,
    positionSchema,
    {
      ...(orc?.keyProvider && { orc: { ...orc, missingKey: 'error' } }),
      ...(signal && { parquetReadSignal: signal }),
      validateStoredSchema(hasField, childIds, isRequired) {
        const path = [POSITION_DELETE_ROW_ID];
        if (hasField(path)) {
          if (validateImport && !isRequired(path)) {
            throw new IcebergError(
              'CORRUPT_DATA',
              'Position delete payload must be a required struct in ' +
                file.path,
            );
          }
          children = childIds;
        }
      },
      resolveSchema(_type, storedFieldPath) {
        if (children) {
          fields = storedPayloadFields(
            table,
            children,
            file.path,
            embeddedSchema,
            storedFieldPath,
          );
        }
        return positionDeleteSchema(fields);
      },
    },
    encryption,
  );
  async function* records():
    AsyncGenerator<PositionDeleteRecord, void, unknown> {
    for await (const { file_path: path, pos: position, row } of rows) {
      signal?.throwIfAborted();
      if (
        typeof path !== 'string' ||
        typeof position !== 'bigint' ||
        position < 0n
      ) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Invalid delete row in ${file.path}`,
        );
      }
      const payload = fields ? projectDeletePayload(fields, row) : undefined;
      yield { path, position, payload };
    }
  }
  return {
    get fields() {
      return fields;
    },
    records: records(),
  };
}

export async function readPositionDeleteRecords(
  io: FileIO,
  file: ContentFileDescriptor,
  table: TableMetadata,
  encryption?: EncryptionOptions,
  orc?: OrcKeyOptions,
  embeddedSchema?: Schema,
) {
  const reader = positionDeleteRecordReader(
    io, file, table, { encryption, orc, embeddedSchema },
  );
  const records: PositionDeleteRecord[] = [];
  for await (const record of reader.records) {
    records.push(record);
  }
  return { fields: reader.fields, records };
}
