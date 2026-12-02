import { AsyncLocalStorage } from 'node:async_hooks';
import type {
  CatalogChangeEventPrincipal,
  CatalogChangeEventRequest,
} from './catalog-change-events.js';

export interface CatalogChangeEventContext {
  readonly principal: CatalogChangeEventPrincipal;
  readonly request: CatalogChangeEventRequest;
}

const context = new AsyncLocalStorage<CatalogChangeEventContext>();

export function runWithCatalogChangeEventContext<Value>(
  value: CatalogChangeEventContext,
  action: () => Value,
): Value {
  return context.run(value, action);
}

export function currentCatalogChangeEventContext():
  CatalogChangeEventContext | undefined {
  return context.getStore();
}
