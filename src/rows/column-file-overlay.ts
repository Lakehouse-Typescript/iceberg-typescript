import type { Row } from './index.js';
import { rowIdField } from '../metadata/schema/columns.js';
import { IcebergError } from '../errors.js';
import { equalKey } from '../deletes/equality-key-index.js';
import { mapEntries, mapValue } from '../values/map.js';
import { fileFields } from '../values/file-value.js';
import { isArray, isRecord } from '../metadata/index.js';
import type {
  Field,
  IcebergType,
  ListType,
  MapType,
  Schema,
  StructType,
} from '../metadata/index.js';
import type { V4ColumnFile } from '../manifests/v4/types.js';

type OpenRows = (
  schema: Schema,
  column: V4ColumnFile | undefined,
) => AsyncGenerator<Row, void, unknown>;
type Ownership = ReadonlyMap<number, number>;

interface ValueProjection {
  sources: ReadonlySet<number>;
  project(source: number): IcebergType | undefined;
  read(values: readonly unknown[]): unknown;
}

function ownValue(row: unknown, name: string): unknown {
  return isRecord(row) && Object.hasOwn(row, name) ? (row[name] ?? null) : null;
}

function fieldProjection(
  field: Field,
  ownership: Ownership,
  inherited: number,
  repeated = false,
) {
  const value = valueProjection(
    field.type,
    field.id,
    ownership,
    inherited,
    repeated,
  );
  return {
    name: field.name,
    sources: value.sources,
    project(source: number): Field | undefined {
      const type = value.project(source);
      return type === undefined
        ? undefined
        : { ...field, required: source === 0 && field.required, type };
    },
    read(rows: readonly unknown[]) {
      return value.read(rows.map((row) => ownValue(row, field.name)));
    },
  };
}

function conflictingOwner(
  type: IcebergType,
  id: number,
  ownership: Ownership,
  owner: number,
): boolean {
  const explicit = ownership.get(id);
  if (explicit !== undefined && explicit !== owner) {
    return true;
  }
  if (type === 'file') {
    return fileFields(id).some((child) =>
      conflictingOwner(child.type, child.id, ownership, owner),
    );
  }
  if (typeof type === 'string') {
    return false;
  }
  if (type.type === 'struct') {
    return type.fields.some((child) =>
      conflictingOwner(child.type, child.id, ownership, owner),
    );
  }
  if (type.type === 'list') {
    return conflictingOwner(type.element, type['element-id'], ownership, owner);
  }
  return (
    conflictingOwner(type.key, type['key-id'], ownership, owner) ||
    conflictingOwner(type.value, type['value-id'], ownership, owner)
  );
}

function valueProjection(
  type: IcebergType,
  id: number,
  ownership: Ownership,
  inherited: number,
  repeated: boolean,
): ValueProjection {
  const owner = ownership.get(id) ?? inherited;
  if (type === 'file' && conflictingOwner(type, id, ownership, owner)) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Column files must own complete FILE values for field ID ${id}`,
    );
  }
  if (typeof type !== 'string') {
    if (type.type === 'list') {
      return listProjection(type, id, ownership, owner);
    }
    if (type.type === 'map') {
      return mapProjection(type, id, ownership, owner);
    }
    if (type.fields.length) {
      return structProjection(type, id, ownership, owner, repeated);
    }
  }
  return {
    sources: new Set([owner]),
    project: (source) => (source === owner ? type : undefined),
    read: (values) => values[owner] ?? null,
  };
}

function structureMismatch(id: number, detail: string): Error {
  return new IcebergError(
    'CORRUPT_DATA',
    `Column files disagree on ${detail} for field ID ${id}`,
  );
}

function alignedPresence(
  values: readonly unknown[],
  sources: ReadonlySet<number>,
  owner: number,
  id: number,
): boolean {
  const present = values[owner] != null;
  for (const source of sources) {
    if ((values[source] != null) !== present) {
      throw structureMismatch(id, 'null structure');
    }
  }
  return present;
}

function structProjection(
  type: StructType,
  id: number,
  ownership: Ownership,
  owner: number,
  repeated: boolean,
): ValueProjection {
  const children = type.fields.map((child) =>
    fieldProjection(child, ownership, owner, repeated),
  );
  const sources = new Set(children.flatMap((child) => [...child.sources]));
  const stateSource = sources.has(owner)
    ? owner
    : (sources.values().next().value ?? owner);
  return {
    sources,
    project(source) {
      const fields = children.flatMap((child) => {
        const projected = child.project(source);
        return projected ? [projected] : [];
      });
      return fields.length ? { ...type, fields } : undefined;
    },
    read(values) {
      if (repeated && !alignedPresence(values, sources, stateSource, id)) {
        return null;
      }
      if (!isRecord(values[stateSource])) {
        // Validate split collections even when their enclosing struct is null
        // in its owning file.
        if (sources.size > 1 && values.some(isRecord)) {
          for (const child of children) {
            child.read(values);
          }
        }
        return null;
      }
      return Object.fromEntries(
        children.map((child) => [child.name, child.read(values)]),
      );
    },
  };
}

function shapeType(type: IcebergType): IcebergType {
  return typeof type !== 'string' && type.type === 'struct'
    ? { ...type, fields: [] }
    : type;
}

function listProjection(
  type: ListType,
  id: number,
  ownership: Ownership,
  owner: number,
): ValueProjection {
  const element = valueProjection(
    type.element,
    type['element-id'],
    ownership,
    owner,
    true,
  );
  const sources = new Set([owner, ...element.sources]);
  return {
    sources,
    project(source) {
      if (!sources.has(source)) {
        return;
      }
      const projected = element.project(source);
      return { ...type, element: projected ?? shapeType(type.element) };
    },
    read(values) {
      if (sources.size === 1) {
        return values[owner] ?? null;
      }
      if (!alignedPresence(values, sources, owner, id)) {
        return null;
      }
      const anchor = values[owner];
      if (!isArray(anchor)) {
        throw structureMismatch(id, 'list structure');
      }
      const lists = values.map((value, source) => {
        if (!sources.has(source)) {
          return;
        }
        if (!isArray(value) || value.length !== anchor.length) {
          throw structureMismatch(id, 'list lengths');
        }
        return value;
      });
      return anchor.map((_, index) =>
        element.read(lists.map((list) => list?.[index] ?? null)),
      );
    },
  };
}

function keyedEntries(
  value: unknown,
  id: number,
): Map<string, [unknown, unknown]> {
  const entries = mapEntries(value);
  if (!entries) {
    throw structureMismatch(id, 'map structure');
  }
  const keyed = new Map<string, [unknown, unknown]>();
  for (const [key, item] of entries) {
    const identity = equalKey([key]);
    if (keyed.has(identity)) {
      throw structureMismatch(id, 'unique map keys');
    }
    keyed.set(identity, [key, item]);
  }
  return keyed;
}

function mapProjection(
  type: MapType,
  id: number,
  ownership: Ownership,
  owner: number,
): ValueProjection {
  if (conflictingOwner(type.key, type['key-id'], ownership, owner)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Column-file overlays cannot replace individual map keys for ' +
        'field ID ' +
        `${id}`,
    );
  }
  const item = valueProjection(
    type.value,
    type['value-id'],
    ownership,
    owner,
    true,
  );
  const sources = new Set([owner, ...item.sources]);
  return {
    sources,
    project(source) {
      if (!sources.has(source)) {
        return;
      }
      const value = item.project(source);
      return {
        ...type,
        value: value ?? shapeType(type.value),
        'value-required': value !== undefined && type['value-required'],
      };
    },
    read(values) {
      if (sources.size === 1) {
        return values[owner] ?? null;
      }
      if (!alignedPresence(values, sources, owner, id)) {
        return null;
      }
      const anchor = keyedEntries(values[owner], id);
      const maps = values.map((value, source) => {
        if (!sources.has(source)) {
          return;
        }
        const map = source === owner ? anchor : keyedEntries(value, id);
        if (map.size !== anchor.size) {
          throw structureMismatch(id, 'map keys');
        }
        return map;
      });
      return mapValue(
        Array.from(anchor, ([identity, [key]]) => [
          key,
          item.read(
            maps.map((map) => {
              if (map && !map.has(identity)) {
                throw structureMismatch(id, 'map keys');
              }
              return map?.get(identity)?.[1] ?? null;
            }),
          ),
        ]),
      );
    },
  };
}

/**
 * Joins physical rows before applying deletes, predicates, or lineage. File 0
 * is always the base.
 */
export async function* overlayColumnRows(
  schema: Schema,
  columns: readonly V4ColumnFile[],
  expectedRows: bigint,
  open: OpenRows,
): AsyncGenerator<Row, void, unknown> {
  const ownership = new Map<number, number>();
  for (const [index, file] of columns.entries()) {
    for (const id of file.fieldIds) {
      if (id === rowIdField.id || ownership.has(id)) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Invalid column-file ownership for field ID ${id}`,
        );
      }
      ownership.set(id, index + 1);
    }
  }
  const projection = schema.fields.map((field) =>
    fieldProjection(field, ownership, 0),
  );
  const inputs = [undefined, ...columns].map((column, index) => {
    const fields = projection.flatMap((field) => {
      const projected = field.project(index);
      return projected ? [projected] : [];
    });
    // The base file always supplies physical positions, even for a projection
    // made entirely of overlays.
    return column === undefined || fields.length
      ? open({ ...schema, fields }, column)
      : undefined;
  });
  try {
    for (let position = 0n; ; position++) {
      const next = await Promise.all(inputs.map((input) => input?.next()));
      const base = next[0];
      if (
        base?.done &&
        position === expectedRows &&
        next.every((result) => result === undefined || result.done)
      ) {
        return;
      }
      if (position >= expectedRows || next.some((result) => result?.done)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Column files must have the same physical row count as their base',
        );
      }
      const rows = next.map((result) =>
        result && !result.done ? result.value : null,
      );
      yield Object.fromEntries(
        projection.map((field) => [field.name, field.read(rows)]),
      );
    }
  } finally {
    await Promise.allSettled(inputs.map((input) => input?.return(undefined)));
  }
}
