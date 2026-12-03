import { IcebergError } from '../../errors.js';
import { isStoredValueExpression }
  from '../../expressions/stored-expression.js';
import { schemaMembers } from '../../metadata/schema/fields.js';
import type { IcebergType, Schema } from '../../metadata/index.js';
import type { ReadProjection, validateImportDefaults }
  from '../../io/read/projection.js';

export type ImportDefaultCheck = NonNullable<
  ReadProjection[typeof validateImportDefaults]
>;

function hasWriteDefault(member: object): boolean {
  const value = 'write-default' in member ? member['write-default'] : undefined;
  return value != null && !(isStoredValueExpression(value) &&
    value.type === 'literal' && value.value === null);
}

function hasDefaults(type: IcebergType): boolean {
  return schemaMembers(type).some(
    (member) => hasWriteDefault(member) || hasDefaults(member.type),
  );
}

export function prepareImportDefaultCheck(
  current: Schema,
  location: string,
  identity: ReadonlyMap<number, unknown>,
): ImportDefaultCheck | undefined {
  if (!hasDefaults(current)) {
    return;
  }
  return (schema, hasField) => {
    function visit(
      type: IcebergType, parent: readonly number[], names: readonly string[],
    ): void {
      for (const member of schemaMembers(type)) {
        const path = [...parent, member.id];
        const field = [...names, member.name];
        if (hasField(path)) {
          visit(member.type, path, field);
        } else if (hasWriteDefault(member) &&
            (parent.length > 0 || !identity.has(member.id))) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Missing field with a write default: ${field.join('.')
              } in ${location}`,
          );
        }
      }
    }
    visit(schema, [], []);
  };
}
