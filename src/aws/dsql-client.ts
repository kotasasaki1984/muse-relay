export interface PgQueryResult<T = Record<string, unknown>> {
  rows: T[];
  rowCount?: number | null;
}

export interface PgQueryable {
  query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<PgQueryResult<T>>;
}

export interface PgTransactionClient extends PgQueryable {
  transaction<T>(fn: (tx: PgQueryable) => Promise<T>): Promise<T>;
}

export interface DsqlConnectionConfig {
  endpoint: string;
  dbUser: string;
  region: string;
  roleMode: "runtime" | "migration";
  ssl?: boolean;
}

/**
 * R14: Fail-closed DSQL connection config validation.
 * - Runtime MUST NOT use admin user.
 * - TLS (ssl !== false) is mandatory.
 */
export function validateDsqlConnectionConfig(cfg: DsqlConnectionConfig): void {
  if (!cfg.endpoint || !cfg.endpoint.trim()) throw new Error("DSQL endpoint is required");
  if (!cfg.region || !cfg.region.trim()) throw new Error("DSQL region is required");
  if (!cfg.dbUser || !cfg.dbUser.trim()) throw new Error("DSQL dbUser is required");
  if (cfg.ssl === false) throw new Error("DSQL TLS (ssl) must not be disabled (R14)");
  if (cfg.roleMode === "runtime" && cfg.dbUser.trim().toLowerCase() === "admin") {
    throw new Error("DSQL runtime connection must not use admin role; use least-privilege relay_app (R14)");
  }
}

export function isDsqlOccError(err: unknown): boolean {
  if (!err || typeof err !== "object") return false;
  const e = err as { code?: string; message?: string };
  if (e.code === "40001") return true;
  if (typeof e.message === "string" && /OC00[01]|serialization|conflict/i.test(e.message)) return true;
  return false;
}

export async function withOccRetry<T>(
  fn: () => Promise<T>,
  options: { maxAttempts?: number; baseDelayMs?: number; random?: () => number } = {},
): Promise<T> {
  const maxAttempts = options.maxAttempts ?? 5;
  const baseDelayMs = options.baseDelayMs ?? 15;
  const random = options.random ?? Math.random;

  let lastErr: unknown;
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      return await fn();
    } catch (err) {
      lastErr = err;
      if (!isDsqlOccError(err) || attempt >= maxAttempts) throw err;
      const delay = baseDelayMs * 2 ** (attempt - 1) + Math.floor(random() * baseDelayMs);
      await new Promise((r) => setTimeout(r, delay));
    }
  }
  throw lastErr;
}
