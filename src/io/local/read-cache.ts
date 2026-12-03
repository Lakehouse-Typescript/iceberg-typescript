import { requiredValue } from '../../required-value.js';
import { ByteBudgetCache } from '../read/byte-budget-cache.js';

export class LocalReadCache<Value> {
  private readonly seen = new Set<string>();
  private readonly entries: ByteBudgetCache<{ bytes: number; value: Value }>;

  constructor(
    budget: number,
    private readonly valueBytes: (value: Value) => number,
  ) {
    this.entries = new ByteBudgetCache(budget, 256);
  }

  repeatedFile(path: string, fingerprint: string): string | undefined {
    const key = JSON.stringify([path, fingerprint]);
    return this.repeatedKey(key) ? key : undefined;
  }

  repeatedKey(key: string): boolean {
    if (this.seen.has(key)) {
      return true;
    }
    if (this.seen.size === 128) {
      const oldest = this.seen.values().next();
      this.seen.delete(requiredValue(
        oldest.value,
        "repeatedKey oldest.value value",
      ));
    }
    this.seen.add(key);
    return false;
  }

  get(key: string): Value | undefined {
    return this.entries.get(key)?.value;
  }

  read(key: string, load: () => Value): Value {
    const hit = this.get(key);
    if (hit !== undefined) {
      return hit;
    }
    const value = load();
    this.set(key, value);
    return value;
  }

  set(
    key: string,
    value: Value,
    options?: { replaceIfFits?: boolean; ifFits?: boolean },
  ): void {
    const bytes = this.valueBytes(value) + key.length * 2 + 96;
    this.entries.set(key, { bytes, value }, {
      requireExisting: options?.replaceIfFits ?? false,
      ifFits: Boolean(options?.replaceIfFits || options?.ifFits),
    });
  }
}
