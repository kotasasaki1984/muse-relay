import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import type { PgQueryable, PgTransactionClient } from "../../src/aws/dsql-client";
import { runDsqlMigrations } from "../../src/aws/migrate-dsql";

export async function createPgliteMuseDb(): Promise<{ db: PgTransactionClient; pg: PGlite }> {
  const pg = new PGlite();
  const db: PgTransactionClient = {
    async query<T = Record<string, unknown>>(sql: string, params?: unknown[]) {
      const res = await pg.query<T>(sql, params);
      return { rows: res.rows, rowCount: res.affectedRows ?? res.rows.length };
    },
    async transaction<T>(fn: (tx: PgQueryable) => Promise<T>): Promise<T> {
      return pg.transaction(async (pgTx) => {
        const tx: PgQueryable = {
          async query<R = Record<string, unknown>>(sql: string, params?: unknown[]) {
            const res = await pgTx.query<R>(sql, params);
            return { rows: res.rows, rowCount: res.affectedRows ?? res.rows.length };
          },
        };
        return fn(tx);
      });
    },
  };

  const sql = readFileSync(resolve("migrations/dsql/0001_init.sql"), "utf8");
  await runDsqlMigrations(db, [{ version: "0001_init", sql }], { rewriteAsyncIndexForLocalPg: true });
  return { db, pg };
}
