import { IcebergError } from '../../errors.js';
import type { Field, FormatVersion, IcebergType }
  from '../../metadata/index.js';
import { allowsPrimitivePromotion } from '../../values/conversion.js';

export const fileReadTypeContext = Symbol('file read type context');

export interface FileReadTypeContext {
  path: string;
  version?: FormatVersion;
}

export interface ReadField {
  path: readonly string[];
  id: number;
  type: IcebergType;
}

export function missingRequiredFieldError(
  field: Pick<Field, 'id' | 'name'>,
): IcebergError<'CORRUPT_DATA'> {
  return new IcebergError(
    'CORRUPT_DATA',
    `Missing required field ${field.name} (ID ${field.id})`,
  );
}

export function checkReadType(
  format: 'Parquet' | 'ORC' | 'Avro',
  stored: string,
  { path, id, type }: ReadField,
  file?: FileReadTypeContext,
): void {
  const requested = typeof type === 'string' ? type : type.type;
  if (allowsPrimitivePromotion(stored, requested, file?.version ?? 4)) {
    return;
  }
  const location = file ? ` in ${JSON.stringify(file.path)}` : '';
  throw new IcebergError(
    'INVALID_ARGUMENT',
    `${format} column ${JSON.stringify(path.join('.'))} (field ${id})` +
      `${location} is ${stored} and cannot be read as ${requested}`,
  );
}
