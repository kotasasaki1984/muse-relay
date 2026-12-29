import { readFileSync } from "node:fs";
import { URL } from "node:url";
import { PGlite } from "@electric-sql/pglite";
import type { PgQueryable, PgQueryResult, PgTransactionClient } from "../../src/adapters/aws/dsql-client";

const dsqlMigration = readFileSync(new URL("../../migrations/dsql/0001_init.sql", import.meta.url), "utf8");

export async function createPgliteClient(): Promise<{ client: PgTransactionClient; pg: PGlite }> {
  const pg = new PGlite();
  await pg.exec(dsqlMigration);

  const client: PgTransactionClient = {
    async query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<PgQueryResult<T>> {
      const res = await pg.query<T>(sql, params);
      return { rows: res.rows, rowCount: res.affectedRows ?? res.rows.length };
    },
    async transaction<T>(fn: (tx: PgQueryable) => Promise<T>): Promise<T> {
      return pg.transaction(async (tx) => {
        const wrapper: PgQueryable = {
          async query<R = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<PgQueryResult<R>> {
            const res = await tx.query<R>(sql, params);
            return { rows: res.rows, rowCount: res.affectedRows ?? res.rows.length };
          },
        };
        return fn(wrapper);
      });
    },
  };

  return { client, pg };
}
