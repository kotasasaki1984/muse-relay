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
  sslMode?: "verify-full";
}

/**
 * Validates Aurora DSQL connection settings (R14):
 * - Runtime lambdas MUST NOT connect as 'admin' (separate runtime app role vs migration role).
 * - TLS mode MUST be 'verify-full'.
 */
export function validateDsqlConnectionConfig(cfg: DsqlConnectionConfig): void {
  if (!cfg.endpoint || !cfg.endpoint.trim()) {
    throw new Error("DSQL endpoint is required");
  }
  if (!cfg.dbUser || !cfg.dbUser.trim()) {
    throw new Error("DSQL dbUser is required");
  }
  if (cfg.roleMode === "runtime" && cfg.dbUser.trim().toLowerCase() === "admin") {
    throw new Error("Runtime Lambda must not connect to DSQL as admin role (R14)");
  }
  if (cfg.sslMode && cfg.sslMode !== "verify-full") {
    throw new Error("DSQL TLS mode must be verify-full (R14)");
  }
}

export function isOccRetryableError(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const code = (error as { code?: string }).code ?? "";
  const message = (error as { message?: string }).message ?? "";
  return code === "40001" || message.includes("OC000") || message.includes("OC001");
}

/**
 * Retries Aurora DSQL optimistic concurrency conflicts (SQLSTATE 40001 / OC000 / OC001)
 * from BEGIN with bounded exponential backoff + jitter (R13).
 */
export async function withOccRetry<T>(
  fn: () => Promise<T>,
  options: { maxAttempts?: number; baseDelayMs?: number; random?: () => number } = {},
): Promise<T> {
  const maxAttempts = options.maxAttempts ?? 5;
  const baseDelayMs = options.baseDelayMs ?? 15;
  const random = options.random ?? Math.random;

  let lastError: unknown;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      return await fn();
    } catch (error) {
      lastError = error;
      if (!isOccRetryableError(error) || attempt === maxAttempts) {
        throw error;
      }
      const delay = baseDelayMs * Math.pow(2, attempt - 1) + Math.floor(random() * baseDelayMs);
      await new Promise((resolve) => setTimeout(resolve, delay));
    }
  }
  throw lastError;
}
