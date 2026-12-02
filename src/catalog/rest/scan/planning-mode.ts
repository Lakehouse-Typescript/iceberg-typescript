import { catalogError } from '../../errors.js';
import type {
  RestTableResponse,
  SnapshotLoadMode,
} from '../types.js';
import type {
  Snapshot,
  SnapshotSelection,
} from '../../../metadata/index.js';
import type { RestScanOptions } from './types.js';
import { hasVerifiableManifests } from './selection.js';

export function planningMode(
  table: RestTableResponse,
): 'client' | 'server' | undefined {
  const mode = table.config['scan-planning-mode'];
  if (mode !== undefined && mode !== 'client' && mode !== 'server') {
    throw catalogError(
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
    throw catalogError(
      'INVALID_OPERATION',
      `This table requires ${required}-side planning`,
    );
  }
  return required;
}

export function assertClientPlanning(table: RestTableResponse): void {
  if (planningMode(table) === 'server') {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'This table requires server-side planning through RestCatalog.scan()',
    );
  }
}

export function assertServerPlan(
  table: RestTableResponse,
  options: RestScanOptions,
): void {
  if (table.readRestrictions !== undefined) {
    throw catalogError(
      'INVALID_OPERATION',
      'The table requires server-defined read restrictions',
    );
  }
  if (planningMode(table) === 'client' || options.planning === 'client') {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'This scan requires client-side planning',
    );
  }
}

export function snapshotPlanningMode(
  settings: RestScanOptions,
  source: { snapshot: Snapshot } | undefined,
): RestScanOptions['planning'] {
  if (
    !settings.verifyManifests || !source ||
    !hasVerifiableManifests(source.snapshot)
  ) {
    return settings.planning;
  }
  if (settings.planning === 'server') {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Manifest verification requires client planning',
    );
  }
  return 'client';
}

export function snapshotLoadMode(
  options: SnapshotSelection,
): SnapshotLoadMode {
  return options.snapshotId !== undefined || options.asOf !== undefined
    ? 'all'
    : 'refs';
}
