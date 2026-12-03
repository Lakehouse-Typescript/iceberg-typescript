import type { SchemaTree } from '../../types.js';
import type { VariantField } from '../../../predicate/index.js';

interface ShreddedValue {
  typed: SchemaTree;
  fallback?: SchemaTree;
}

function pair(node: SchemaTree): ShreddedValue | undefined {
  const typedValues = node.children.filter(
    (child) => child.element.name === 'typed_value',
  );
  const raw = node.children.filter((child) => child.element.name === 'value');
  const [typed] = typedValues;
  if (
    typedValues.length !== 1 ||
    !typed ||
    raw.length > 1 ||
    typed.element.repetition_type === 'REPEATED'
  ) {
    return;
  }
  const fallback = raw[0];
  if (!fallback) {
    return { typed };
  }
  const {
    type,
    logical_type: logicalType,
    converted_type: convertedType,
    repetition_type: repetitionType,
  } = fallback.element;
  if (
    type !== 'BYTE_ARRAY' ||
    logicalType ||
    convertedType ||
    repetitionType === 'REPEATED'
  ) {
    return;
  }
  return { typed, fallback };
}

export function shreddedPath(
  root: SchemaTree,
  members: readonly string[],
): ShreddedValue[] | undefined {
  const logical = root.element.logical_type;
  if (
    logical?.type !== 'VARIANT' ||
    (logical.specification_version ?? 1) !== 1 ||
    root.element.repetition_type === 'REPEATED'
  ) {
    return;
  }
  const path: ShreddedValue[] = [];
  let parts = pair(root);
  for (const name of members) {
    if (!parts) {
      return;
    }
    const { typed } = parts;
    if (
      typed.element.type ||
      typed.element.logical_type ||
      typed.element.converted_type
    ) {
      return;
    }
    const matches = typed.children.filter(
      (child) => child.element.name === name,
    );
    const [member] = matches;
    if (matches.length !== 1 || !member) {
      return;
    }
    if (member.element.type || member.element.repetition_type !== 'REQUIRED') {
      return;
    }
    path.push(parts);
    parts = pair(member);
  }
  if (!parts?.typed.element.type || parts.typed.children.length) {
    return;
  }
  path.push(parts);
  return path;
}

export function projectedVariantLeaves(
  root: SchemaTree,
  fields: readonly VariantField[],
): Set<SchemaTree> | undefined {
  const metadata = root.children.filter(
    (child) => child.element.name === 'metadata',
  );
  const element = metadata[0]?.element;
  if (
    !fields.length ||
    metadata.length !== 1 ||
    element?.type !== 'BYTE_ARRAY' ||
    element.repetition_type !== 'REQUIRED' ||
    element.logical_type ||
    element.converted_type
  ) {
    return;
  }
  const leaves = new Set(metadata);
  for (const { members } of fields) {
    const path = shreddedPath(root, members);
    const field = path?.at(-1);
    if (!path || !field) {
      return;
    }
    // Keep the fallback at each level so the normal reader can reconstruct the
    // selected members.
    for (const { fallback } of path) {
      if (fallback) {
        leaves.add(fallback);
      }
    }
    leaves.add(field.typed);
  }
  return leaves;
}
