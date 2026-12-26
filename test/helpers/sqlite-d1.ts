import { readFileSync } from "node:fs";
import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import { URL } from "node:url";

const migration = readFileSync(new URL("../../migrations/0001_init.sql", import.meta.url), "utf8");

class SqliteStatement implements D1PreparedStatement {
  constructor(
    private readonly sqlite: DatabaseSync,
    private readonly sql: string,
    private readonly bindings: SQLInputValue[] = [],
  ) {}

  bind(...values: unknown[]): SqliteStatement {
    return new SqliteStatement(this.sqlite, this.sql, values as SQLInputValue[]);
  }

  async first<T>(column?: string): Promise<T | null> {
    const row = this.sqlite.prepare(this.sql).get(...this.bindings);
    if (!row) return null;
    return (column === undefined ? { ...row } : row[column]) as T;
  }

  async all<T>(): Promise<D1Result<T>> {
    return this.execute<T>();
  }

  async run<T>(): Promise<D1Result<T>> {
    return this.execute<T>();
  }

  raw<T = unknown[]>(options: { columnNames: true }): Promise<[string[], ...T[]]>;
  raw<T = unknown[]>(options?: { columnNames?: false }): Promise<T[]>;
  async raw<T>(options?: { columnNames?: boolean }): Promise<T[] | [string[], ...T[]]> {
    const statement = this.sqlite.prepare(this.sql);
    const names = statement.columns().map(column => column.name);
    const rows = statement.all(...this.bindings).map(row => names.map(name => row[name])) as T[];
    return options?.columnNames ? [names, ...rows] : rows;
  }

  execute<T>(): D1Result<T> {
    const counts = this.sqlite.prepare("SELECT total_changes() AS writes, last_insert_rowid() AS row_id");
    const before = counts.get();
    const rows = this.sqlite.prepare(this.sql).all(...this.bindings);
    const after = counts.get();
    const changes = Number(after?.writes) - Number(before?.writes);
    return {
      success: true,
      results: rows.map(row => ({ ...row })) as T[],
      meta: {
        duration: 0, size_after: 0, rows_read: rows.length, rows_written: changes,
        last_row_id: Number(after?.row_id), changed_db: changes > 0, changes,
      },
    };
  }
}

export function createSqliteD1(): { db: D1Database; sqlite: DatabaseSync } {
  const sqlite = new DatabaseSync(":memory:");
  sqlite.exec(migration);
  const db = {
    prepare: (query: string) => new SqliteStatement(sqlite, query),
    async batch<T>(statements: SqliteStatement[]): Promise<D1Result<T>[]> {
      sqlite.exec("BEGIN");
      try {
        const results = statements.map(statement => statement.execute<T>());
        sqlite.exec("COMMIT");
        return results;
      } catch (error) {
        sqlite.exec("ROLLBACK");
        throw error;
      }
    },
  };
  // The test adapter implements the D1 methods used by this Worker.
  return { db: db as unknown as D1Database, sqlite };
}
