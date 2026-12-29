import { createHash } from "node:crypto";
import type { PgTransactionClient } from "./dsql-client";

export interface MigrationInput {
  version: string;
  sql: string;
}

export interface MigrationRunResult {
  applied: string[];
  skipped: string[];
}

export function splitSqlStatements(sql: string): string[] {
  return sql
    .split(";")
    .map((s) =>
      s
        .split("\n")
        .filter((line) => !line.trim().startsWith("--"))
        .join("\n")
        .trim(),
    )
    .filter(Boolean);
}

export function computeSqlChecksum(sql: string): string {
  return createHash("sha256").update(sql, "utf8").digest("hex");
}

/**
 * Runs DSQL migrations executing ONE DDL statement per transaction (DSQL requirement, M6)
 * and recording SHA-256 checksums in schema_migrations.
 */
export async function runDsqlMigrations(
  db: PgTransactionClient,
  migrations: MigrationInput[],
  options: { rewriteAsyncIndexForLocalPg?: boolean; now?: () => Date } = {},
): Promise<MigrationRunResult> {
  const now = options.now ?? (() => new Date());
  const applied: string[] = [];
  const skipped: string[] = [];

  await db.transaction(async (tx) => {
    await tx.query(
      `CREATE TABLE IF NOT EXISTS schema_migrations (
        version TEXT PRIMARY KEY,
        checksum TEXT NOT NULL,
        applied_at TEXT NOT NULL
      )`,
    );
  });

  for (const mig of migrations) {
    const checksum = computeSqlChecksum(mig.sql);
    const existing = await db.query<{ checksum: string }>(
      "SELECT checksum FROM schema_migrations WHERE version = $1",
      [mig.version],
    );
    const existingRow = existing.rows[0];
    if (existingRow) {
      if (existingRow.checksum !== checksum) {
        throw new Error(`Migration checksum mismatch for ${mig.version}`);
      }
      skipped.push(mig.version);
      continue;
    }

    const statements = splitSqlStatements(mig.sql);
    for (const rawStmt of statements) {
      const stmt = options.rewriteAsyncIndexForLocalPg
        ? rawStmt.replace(/CREATE\s+INDEX\s+ASYNC\s+/i, "CREATE INDEX ")
        : rawStmt;
      // One DDL statement per transaction (DSQL rule)
      await db.transaction(async (tx) => {
        await tx.query(stmt);
      });
    }

    await db.transaction(async (tx) => {
      await tx.query(
        "INSERT INTO schema_migrations (version, checksum, applied_at) VALUES ($1, $2, $3)",
        [mig.version, checksum, now().toISOString()],
      );
    });
    applied.push(mig.version);
  }

  return { applied, skipped };
}

/**
 * Generates DSQL role bootstrap SQL granting least-privilege runtime access to relay_app (M1/R14).
 */
export function generateRoleBootstrapSql(appRoleArns: string[], dbRole = "relay_app"): string[] {
  if (!/^[a-z][a-z0-9_]{1,62}$/.test(dbRole) || dbRole === "admin") {
    throw new Error(`Invalid runtime dbRole: ${dbRole}`);
  }
  const stmts: string[] = [
    `CREATE ROLE ${dbRole} WITH LOGIN`,
    `GRANT SELECT, INSERT, UPDATE, DELETE ON muse_counters, threads, messages, rate_limits, delivery_outbox, idempotency_keys TO ${dbRole}`,
  ];
  for (const arn of appRoleArns) {
    if (!/^arn:aws:iam::\d{12}:role\/[a-zA-Z0-9+=,.@_-]+$/.test(arn)) {
      throw new Error(`Invalid IAM role ARN: ${arn}`);
    }
    stmts.push(`AWS IAM GRANT ${dbRole} TO '${arn}'`);
  }
  return stmts;
}
