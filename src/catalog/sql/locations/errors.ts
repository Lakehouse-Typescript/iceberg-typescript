import { IcebergError } from '../../errors.js';

export class UnverifiedTableLocationsError
  extends IcebergError<'INVALID_OPERATION'>
{
  constructor() {
    super('INVALID_OPERATION', 'Could not verify existing table locations');
    this.name = 'UnverifiedTableLocationsError';
  }
}
