import type { RestTable } from '../catalog/rest/table.js';
import type { RestScanOptions } from '../catalog/rest/scan/types.js';
import type { IcebergTable } from '../table/iceberg-table.js';
import { invalid } from './arguments.js';

const rowVerificationOptions: readonly (keyof RestScanOptions)[] = [
  'limit', 'where', 'filter', 'columns',
];

export function checkValidationOptions(
  options: RestScanOptions,
  verify: boolean,
): void {
  const command = verify ? '--verify-rows' : 'validate';
  for (const option of rowVerificationOptions) {
    if (options[option] !== undefined) {
      invalid(`${command} cannot be combined with the ${option} option`);
    }
  }
}

export async function verifyRows(
  table: IcebergTable | RestTable,
  options: RestScanOptions,
) {
  let rows = 0n;
  const paths = new Set<string>();
  for await (const _row of table.scan({
    ...options,
    verifyManifests: true,
    dataFileObserver(path) {
      paths.add(path);
      options.dataFileObserver?.(path);
    },
  })) {
    rows++;
  }
  return { dataFiles: paths.size, rows };
}
