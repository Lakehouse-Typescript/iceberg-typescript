import { functionRelation } from '../../catalog/function.js';
import type {
  PostgreSQLPool,
  PostgreSQLQueries,
} from '../database.js';

export class PostgreSQLFunctionRelation {
  private cache: { available: boolean; expiresAt: number } | undefined;
  private lookup: Promise<boolean> | undefined;

  constructor(private readonly pool: PostgreSQLPool) {}

  async has(db: PostgreSQLQueries): Promise<boolean> {
    if (db !== this.pool) {
      return this.query(db);
    }
    const now = Date.now();
    if (this.cache && this.cache.expiresAt > now) {
      return this.cache.available;
    }
    const lookup = this.lookup ?? this.query(db);
    this.lookup = lookup;
    try {
      const available = await lookup;
      this.cache = { available, expiresAt: Date.now() + 100 };
      return available;
    } finally {
      if (this.lookup === lookup) {
        this.lookup = undefined;
      }
    }
  }

  markAvailable(): void {
    this.cache = { available: true, expiresAt: Date.now() + 100 };
    this.lookup = undefined;
  }

  private async query(db: PostgreSQLQueries): Promise<boolean> {
    return (await db.query('SELECT to_regclass($1) IS NOT NULL AS ready', [
      functionRelation,
    ])).rows[0]?.ready === true;
  }
}
