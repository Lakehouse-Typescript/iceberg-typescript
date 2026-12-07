import { catalogError } from '../../errors.js';

export const restScanPlanTables = Object.freeze({
  plans: 'iceberg_rest_scan_plans',
  tasks: 'iceberg_rest_scan_plan_tasks',
});

export function validateRestScanPlan(
  planId: string,
  value: string,
  expiresAt: number,
): void {
  if (typeof planId !== 'string' || !planId || typeof value !== 'string') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid REST scan plan');
  }
  if (!Number.isSafeInteger(expiresAt) || expiresAt <= Date.now()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid REST scan plan expiry');
  }
}

export function validateRestScanTaskId(
  taskId: unknown,
): asserts taskId is string {
  if (typeof taskId !== 'string' || !taskId) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid scan task ID');
  }
}
