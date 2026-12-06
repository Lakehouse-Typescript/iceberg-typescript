interface CacheOptions {
  keepExisting?: boolean;
  requireExisting?: boolean;
  ifFits?: boolean;
}

export class ByteBudgetCache<Entry extends { bytes: number }> {
  private readonly entries = new Map<string, Entry>();
  private bytes = 0;

  constructor(
    private readonly budget: number,
    private readonly capacity: number,
  ) {}

  get storedBytes(): number {
    return this.bytes;
  }

  peek(key: string): Entry | undefined {
    return this.entries.get(key);
  }

  delete(key: string): boolean {
    const entry = this.entries.get(key);
    if (entry === undefined) {
      return false;
    }
    this.entries.delete(key);
    this.bytes -= entry.bytes;
    return true;
  }

  get(key: string): Entry | undefined {
    const entry = this.entries.get(key);
    if (entry) {
      this.entries.delete(key);
      this.entries.set(key, entry);
    }
    return entry;
  }

  set(key: string, entry: Entry, options?: CacheOptions): void {
    if (entry.bytes > this.budget) {
      return;
    }
    const old = this.entries.get(key);
    if ((old && options?.keepExisting) || (!old && options?.requireExisting)) {
      return;
    }
    if (
      options?.ifFits &&
      (this.bytes - (old?.bytes ?? 0) + entry.bytes > this.budget ||
        (!old && this.entries.size >= this.capacity))
    ) {
      return;
    }
    if (old) {
      this.entries.delete(key);
      this.bytes -= old.bytes;
    }
    while (
      this.bytes + entry.bytes > this.budget ||
      this.entries.size >= this.capacity
    ) {
      const oldest = this.entries.entries().next();
      if (oldest.done) {
        return;
      }
      const [key, value] = oldest.value;
      this.entries.delete(key);
      this.bytes -= value.bytes;
    }
    this.entries.set(key, entry);
    this.bytes += entry.bytes;
  }
}
