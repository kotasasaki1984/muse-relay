import type { SecretProvider } from "../../core/ports";

export interface SsmBatchFetcher {
  getParameters(names: string[]): Promise<Record<string, string | undefined>>;
}

export interface SsmSecretProviderOptions {
  /** Explicit map of config key -> SSM parameter name (no wildcard / GetParametersByPath, R15). */
  parameterMap: Record<string, string>;
  requiredKeys: string[];
  fetcher: SsmBatchFetcher;
  ttlMs?: number;
  now?: () => number;
}

/**
 * Loads explicit SSM SecureString parameters with TTL caching and fail-closed validation (R15).
 */
export class SsmSecretProvider implements SecretProvider {
  private cached: { values: Record<string, string | undefined>; expiresAt: number } | null = null;
  private readonly ttlMs: number;
  private readonly now: () => number;

  constructor(private readonly options: SsmSecretProviderOptions) {
    this.ttlMs = options.ttlMs ?? 60_000;
    this.now = options.now ?? (() => Date.now());
  }

  invalidate(): void {
    this.cached = null;
  }

  async load(): Promise<Record<string, string | undefined>> {
    const current = this.now();
    if (this.cached && current < this.cached.expiresAt) {
      return this.cached.values;
    }

    const entries = Object.entries(this.options.parameterMap);
    const paramNames = entries.map(([, paramName]) => paramName);
    const fetched = await this.options.fetcher.getParameters(paramNames);

    const resolved: Record<string, string | undefined> = {};
    for (const [key, paramName] of entries) {
      const value = fetched[paramName];
      resolved[key] = value && value.length > 0 ? value : undefined;
    }

    for (const required of this.options.requiredKeys) {
      if (!resolved[required]) {
        // Fail closed: clear cache and throw without printing secret names/values
        this.cached = null;
        throw new Error(`missing_required_secret:${required}`);
      }
    }

    this.cached = { values: resolved, expiresAt: current + this.ttlMs };
    return resolved;
  }
}
