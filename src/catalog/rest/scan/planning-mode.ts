import { IcebergError } from '../../../errors.js';
import type { RestTableResponse } from '../types.js';

export function planningMode(
  table: RestTableResponse,
): 'client' | 'server' | undefined {
  const mode = table.config['scan-planning-mode'];
  if (mode !== undefined && mode !== 'client' && mode !== 'server') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown REST scan planning mode ${mode}`,
    );
  }
  return mode;
}

export function requireTablePlanningMode(
  table: RestTableResponse,
  requested: 'client' | 'server' | undefined,
): ReturnType<typeof planningMode> {
  const required = planningMode(table);
  if (required && requested && required !== requested) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `This table requires ${required}-side planning`,
    );
  }
  return required;
}

export function assertClientPlanning(table: RestTableResponse): void {
  if (planningMode(table) === 'server') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'This table requires server-side planning through RestCatalog.scan()',
    );
  }
}
