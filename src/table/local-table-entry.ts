import { createRequire } from 'node:module';
import { IcebergError } from '../errors.js';
import { isRecord } from '../metadata/schema/values.js';

type LocalTableModule = typeof import('./local-table.js');
type LocalTableClass = LocalTableModule['LocalTable'];
export type LocalTable = import('./local-table.js').LocalTable;

const require = createRequire(import.meta.url);
const target = function() {};

function loadLocalTable(): LocalTableClass {
  if (LocalTable === deferred) {
    require('./local-table.js');
  }
  return LocalTable;
}

// The proxy exposes the published class without eagerly loading its module.
function deferLocalTable(): LocalTableClass;
function deferLocalTable(): object {
  return new Proxy(target, {
    get(_target, key, receiver: unknown): unknown {
      const table = loadLocalTable();
      return Reflect.get(table, key, receiver === deferred ? table : receiver);
    },
    has(_target, key) {
      return Reflect.has(loadLocalTable(), key);
    },
    getPrototypeOf() {
      return Reflect.getPrototypeOf(loadLocalTable());
    },
    getOwnPropertyDescriptor(_target, key) {
      loadLocalTable();
      return Reflect.getOwnPropertyDescriptor(target, key);
    },
    ownKeys() {
      loadLocalTable();
      return Reflect.ownKeys(target);
    },
    construct(_target, args: unknown[], newTarget): object {
      const table = loadLocalTable();
      const instance: unknown = Reflect.construct(
        table, args, newTarget === deferred ? table : newTarget,
      );
      if (!isRecord(instance)) {
        throw new IcebergError('INTERNAL_ERROR', 'Invalid local table');
      }
      return instance;
    },
    apply(_target, receiver: unknown, args: unknown[]): unknown {
      return Reflect.apply(loadLocalTable(), receiver, args);
    },
  });
}

const deferred = deferLocalTable();
export let LocalTable = deferred;

/** Publish the real class when the first writer or catalog loads it. */
export function publishLocalTable(table: LocalTableClass): void {
  if (LocalTable !== table) {
    Object.defineProperties(target, Object.getOwnPropertyDescriptors(table));
    Object.setPrototypeOf(target, Reflect.getPrototypeOf(table));
    LocalTable = table;
  }
}
