import { readdirSync, readFileSync } from "node:fs";
import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import { fileURLToPath, URL } from "node:url";

const migrationsDir = fileURLToPath(new URL("../../migrations", import.meta.url));
const migrations = readdirSync(migrationsDir)
  .filter((name) => name.endsWith(".sql"))
  .sort()
  .map((name) => readFileSync(new URL(`../../migrations/${name}`, import.meta.url), "utf8"));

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
    const names = statement.columns().map((column) => column.name);
    const rows = statement.all(...this.bindings).map((row) => names.map((name) => row[name])) as T[];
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
      results: rows.map((row) => ({ ...row })) as T[],
      meta: {
        duration: 0, size_after: 0, rows_read: rows.length, rows_written: changes,
        last_row_id: Number(after?.row_id), changed_db: changes > 0, changes,
      },
    };
  }
}

export function createSqliteD1(): { db: D1Database; sqlite: DatabaseSync } {
  const sqlite = new DatabaseSync(":memory:");
  for (const sql of migrations) sqlite.exec(sql);

  const db = {
    prepare(sql: string) {
      return new SqliteStatement(sqlite, sql);
    },
    async batch<T>(statements: SqliteStatement[]): Promise<D1Result<T>[]> {
      sqlite.exec("BEGIN");
      try {
        const results = statements.map((statement) => statement.execute<T>());
        sqlite.exec("COMMIT");
        return results;
      } catch (error) {
        sqlite.exec("ROLLBACK");
        throw error;
      }
    },
    async dump() {
      return new ArrayBuffer(0);
    },
    async exec(sql: string) {
      sqlite.exec(sql);
      return { count: 1, duration: 0 };
    },
    withSession() {
      return db as unknown as D1DatabaseSession;
    },
  } as unknown as D1Database;

  return { db, sqlite };
}
