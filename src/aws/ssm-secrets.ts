import type { SecretProvider } from "./ports";

export interface SsmParameterFetcher {
  getParameters(names: string[], signal?: AbortSignal): Promise<Record<string, string>>;
}

export interface SsmSecretProviderOptions {
  parameterMap: Record<string, string>;
  requiredKeys: string[];
  fetcher: SsmParameterFetcher;
  ttlMs?: number;
  fetchTimeoutMs?: number;
}

export class SsmSecretProvider implements SecretProvider {
  private cached: Record<string, string> | null = null;
  private cachedAtMs = 0;

  constructor(private readonly options: SsmSecretProviderOptions) {}

  async getSecrets(nowMs = Date.now()): Promise<Record<string, string>> {
    const ttlMs = this.options.ttlMs ?? 60_000;
    if (this.cached && nowMs - this.cachedAtMs < ttlMs) {
      return this.cached;
    }

    const paramNames = Object.values(this.options.parameterMap);
    if (paramNames.length === 0) {
      if (this.options.requiredKeys.length > 0) {
        throw new Error(`Missing required SSM secrets: ${this.options.requiredKeys.join(", ")}`);
      }
      return {};
    }

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.options.fetchTimeoutMs ?? 5000);
    let raw: Record<string, string>;
    try {
      raw = await this.options.fetcher.getParameters(paramNames, controller.signal);
    } finally {
      clearTimeout(timer);
    }

    const resolved: Record<string, string> = {};
    for (const [key, paramName] of Object.entries(this.options.parameterMap)) {
      const val = raw[paramName];
      if (val !== undefined && val !== "") {
        resolved[key] = val;
      }
    }

    const missing = this.options.requiredKeys.filter((k) => !resolved[k]);
    if (missing.length > 0) {
      throw new Error(`Missing required SSM secrets: ${missing.join(", ")}`);
    }

    this.cached = resolved;
    this.cachedAtMs = nowMs;
    return resolved;
  }

  invalidate(): void {
    this.cached = null;
    this.cachedAtMs = 0;
  }
}
