import { IcebergError } from '../../../errors.js';
import type {
  ColumnData,
  FileMetaData,
  SchemaElement,
  SchemaTree,
} from '../../types.js';
type Member = { name: string; column: string };
export type ParquetStruct = { optional: boolean; members: Member[] };

export interface ParquetStructColumns {
  schema: SchemaElement[];
  structs: Map<string, ParquetStruct>;
  paths: Map<string, string>;
}

export function planParquetStructColumns(
  tree: SchemaTree,
  plainStructs: ReadonlySet<string>,
  reservedNames: readonly string[],
): ParquetStructColumns | undefined {
  if (!plainStructs.size) {
    return;
  }
  const used = new Set(reservedNames);
  const schema: SchemaElement[] = [];
  const structs = new Map<string, ParquetStruct>();
  const paths = new Map<string, string>();
  let nextName = 0;
  let topLevel = 0;
  function keep(node: SchemaTree): void {
    schema.push(node.element);
    for (const child of node.children) {
      keep(child);
    }
  }
  for (const child of tree.children) {
    const optional = child.element.repetition_type === 'OPTIONAL';
    // A required leaf gives us the parent's validity without looking at child
    // nulls.
    const anchor = optional
      ? child.children.find(
          (leaf) => leaf.element.repetition_type === 'REQUIRED',
        )
      : undefined;
    const eligible =
      (!optional || anchor !== undefined) &&
      plainStructs.has(child.element.name) &&
      child.children.length > 0 &&
      (optional || child.element.repetition_type === 'REQUIRED') &&
      child.children.every(
        (leaf) =>
          !leaf.children.length &&
          leaf.element.type &&
          (!optional ||
            (leaf.element.converted_type !== 'JSON' &&
              leaf.element.logical_type?.type !== 'JSON')) &&
          (leaf.element.repetition_type === 'REQUIRED' ||
            (leaf.element.repetition_type === 'OPTIONAL' &&
              (!optional ||
                leaf.element.type === 'INT32' ||
                (leaf.element.type === 'BYTE_ARRAY' &&
                  (leaf.element.converted_type === 'UTF8' ||
                    leaf.element.logical_type?.type === 'STRING'))))),
      );
    if (!eligible) {
      keep(child);
      topLevel++;
      continue;
    }
    const members: Member[] = [];
    for (const leaf of child.children) {
      let column: string;
      do {
        column = `structLeaf${nextName++}`;
      } while (used.has(column));
      const member = { name: leaf.element.name, column };
      if (leaf === anchor) {
        members.unshift(member);
      } else {
        members.push(member);
      }
      const element: SchemaElement = { ...leaf.element, name: column };
      if (optional && leaf.element.repetition_type === 'OPTIONAL') {
        element.structLeafDefinition = 2;
      }
      if (optional) {
        element.repetition_type = 'OPTIONAL';
      }
      paths.set(JSON.stringify(leaf.path), column);
      schema.push(element);
      topLevel++;
    }
    structs.set(child.element.name, { optional, members });
  }
  if (!structs.size) {
    return;
  }
  return {
    schema: [{ ...tree.element, num_children: topLevel }, ...schema],
    structs,
    paths,
  };
}

export function flattenParquetStructRead(
  metadata: FileMetaData,
  plan: ParquetStructColumns,
  columns?: readonly string[],
): { metadata: FileMetaData; columns?: string[] } {
  const rowGroups = metadata.row_groups.map((group) => ({
    ...group,
    columns: group.columns.map((column) => {
      const data = column.meta_data;
      const name = data && plan.paths.get(JSON.stringify(data.path_in_schema));
      return data && name
        ? { ...column, meta_data: { ...data, path_in_schema: [name] } }
        : column;
    }),
  }));
  const selected = columns && flattenedParquetColumns(plan, columns);
  return {
    metadata: { ...metadata, schema: plan.schema, row_groups: rowGroups },
    ...(selected && { columns: selected }),
  };
}

export function flattenedParquetColumns(
  plan: ParquetStructColumns,
  columns: readonly string[],
): string[] {
  return columns.flatMap(
    (name) =>
      plan.structs.get(name)?.members.map((member) => member.column) ?? [name],
  );
}

function pageValidity(page: ColumnData): Uint8Array | unknown[] | undefined {
  if (page.structParentValidity) {
    return page.structParentValidity;
  }
  const packed = page.packedUtf8 ?? page.packedInt32;
  if (packed) {
    return packed.nullBitmap;
  }
  const values = page.columnData;
  if (Array.isArray(values)) {
    return values;
  }
}

function validityByte(bitmap: Uint8Array | undefined, offset: number): number {
  if (!bitmap) {
    return 0xff;
  }
  const byte = offset >>> 3;
  return (
    ((bitmap[byte] ?? 0) | ((bitmap[byte + 1] ?? 0) << 8)) >>> (offset & 7)
  );
}

function equalValidity(
  left: ReturnType<typeof pageValidity>,
  right: ReturnType<typeof pageValidity>,
  leftOffset: number,
  rightOffset: number,
  length: number,
): boolean {
  if ((!left && !right) || (left === right && leftOffset === rightOffset)) {
    return true;
  }
  if (Array.isArray(left) || Array.isArray(right)) {
    for (let index = 0; index < length; index++) {
      const leftRow = leftOffset + index;
      const rightRow = rightOffset + index;
      const leftValid = Array.isArray(left)
        ? left[leftRow] !== null
        : (validityByte(left, leftRow) & 1) !== 0;
      const rightValid = Array.isArray(right)
        ? right[rightRow] !== null
        : (validityByte(right, rightRow) & 1) !== 0;
      if (leftValid !== rightValid) {
        return false;
      }
    }
    return true;
  }
  for (let index = 0; index < length; index += 8) {
    const mask = (1 << Math.min(8, length - index)) - 1;
    if (
      (mask &
        (validityByte(left, leftOffset + index) ^
          validityByte(right, rightOffset + index))) !==
      0
    ) {
      return false;
    }
  }
  return true;
}

export function validateParquetStructColumns(
  plan: ParquetStructColumns,
  chunks: ReadonlyMap<string, ColumnData[]>,
  length: number,
): void {
  for (const { optional, members } of plan.structs.values()) {
    const columns = members.map((member) => {
      const pages = chunks.get(member.column);
      if (!pages?.length) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Missing Parquet struct column ${member.name}`,
        );
      }
      for (const page of pages) {
        if (
          (page.packedUtf8?.length ??
            page.packedInt32?.length ??
            page.columnData.length) !==
          page.rowEnd - page.rowStart
        ) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Invalid Parquet struct column coverage',
          );
        }
      }
      return pages;
    });
    const [first, ...siblings] = columns;
    if (!optional || !first || !siblings.length) {
      continue;
    }
    for (const sibling of siblings) {
      let left = 0;
      let right = 0;
      for (let row = 0; row < length;) {
        const a = first[left];
        const b = sibling[right];
        if (!a || !b || a.rowStart > row || b.rowStart > row) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Invalid Parquet struct column coverage',
          );
        }
        const end = Math.min(a.rowEnd, b.rowEnd, length);
        if (end <= row) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Invalid Parquet struct column coverage',
          );
        }
        if (
          !equalValidity(
            pageValidity(a),
            pageValidity(b),
            row - a.rowStart,
            row - b.rowStart,
            end - row,
          )
        ) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Inconsistent Parquet struct definition levels',
          );
        }
        if (a.rowEnd === end) {
          left++;
        }
        if (b.rowEnd === end) {
          right++;
        }
        row = end;
      }
    }
  }
}
