import { lookup as dnsLookup } from "node:dns/promises";

export type DnsLookupFn = (hostname: string) => Promise<{ address: string; family: number }[]>;

export interface SsrfValidationOptions {
  allowedHostsCsv?: string;
  /** Default true (fail-closed, M7/D5). Only disable in explicit synthetic unit tests. */
  requireAllowlist?: boolean;
  dnsLookupFn?: DnsLookupFn;
}

export interface SsrfValidationResult {
  ok: true;
  url: URL;
  resolvedIps: string[];
}

export interface SsrfRejection {
  ok: false;
  reason: string;
}

const SECRET_QUERY_KEYS = new Set([
  "token",
  "access_token",
  "api_key",
  "apikey",
  "key",
  "secret",
  "sig",
  "signature",
  "auth",
  "authorization",
  "password",
]);

function isPrivateIpv4(ip: string): boolean {
  const parts = ip.split(".").map(Number);
  if (parts.length !== 4 || parts.some((n) => !Number.isInteger(n) || n < 0 || n > 255)) return false;
  const a = parts[0] ?? -1;
  const b = parts[1] ?? -1;
  if (a === 0 || a === 10 || a === 127) return true;
  if (a === 169 && b === 254) return true;
  if (a === 172 && b >= 16 && b <= 31) return true;
  if (a === 192 && b === 168) return true;
  if (a === 100 && b >= 64 && b <= 127) return true;
  if (a >= 224) return true;
  return false;
}

function isPrivateIpv6(ip: string): boolean {
  const lower = ip.toLowerCase().replace(/^[|]$/g, "");
  if (lower === "::1" || lower === "::") return true;
  if (lower.startsWith("fe80:") || lower.startsWith("fc") || lower.startsWith("fd")) return true;
  if (lower.startsWith("::ffff:")) {
    const mapped = lower.slice("::ffff:".length);
    if (isPrivateIpv4(mapped)) return true;
  }
  return false;
}

export function isPrivateIpAddress(ip: string): boolean {
  return isPrivateIpv4(ip) || isPrivateIpv6(ip);
}

function parseAllowlist(csv?: string): string[] {
  if (!csv) return [];
  return csv
    .split(",")
    .map((h) => h.trim().toLowerCase())
    .filter(Boolean);
}

export function validateWebhookUrlStatic(
  rawUrl: string,
  options: Pick<SsrfValidationOptions, "allowedHostsCsv" | "requireAllowlist"> = {},
): { ok: true; url: URL } | SsrfRejection {
  let url: URL;
  try {
    url = new URL(rawUrl);
  } catch {
    return { ok: false, reason: "invalid_url" };
  }
  if (url.protocol !== "https:") return { ok: false, reason: "non_https_scheme" };
  if (url.username || url.password) return { ok: false, reason: "embedded_credentials_forbidden" };

  for (const key of url.searchParams.keys()) {
    if (SECRET_QUERY_KEYS.has(key.toLowerCase())) {
      return { ok: false, reason: "secret_query_param_forbidden" };
    }
  }

  const host = url.hostname.toLowerCase().replace(/^[|]$/g, "");
  if (!host || host === "localhost" || host.endsWith(".localhost") || host.endsWith(".internal") || host.endsWith(".local")) {
    return { ok: false, reason: "private_hostname" };
  }
  if (isPrivateIpAddress(host)) return { ok: false, reason: "private_ip_literal" };

  const requireAllowlist = options.requireAllowlist ?? true;
  const allowlist = parseAllowlist(options.allowedHostsCsv);
  if (requireAllowlist && allowlist.length === 0) {
    return { ok: false, reason: "allowlist_required" };
  }
  if (allowlist.length > 0 && !allowlist.includes(host)) {
    return { ok: false, reason: "host_not_allowlisted" };
  }
  return { ok: true, url };
}

export async function validateWebhookUrl(
  rawUrl: string,
  options: SsrfValidationOptions = {},
): Promise<SsrfValidationResult | SsrfRejection> {
  const staticCheck = validateWebhookUrlStatic(rawUrl, options);
  if (!staticCheck.ok) return staticCheck;

  const lookupFn: DnsLookupFn =
    options.dnsLookupFn ?? ((h) => dnsLookup(h, { all: true }));

  let records: { address: string; family: number }[];
  try {
    records = await lookupFn(staticCheck.url.hostname);
  } catch {
    return { ok: false, reason: "dns_lookup_failed" };
  }
  if (!records.length) return { ok: false, reason: "dns_no_records" };

  for (const rec of records) {
    if (isPrivateIpAddress(rec.address)) {
      return { ok: false, reason: "dns_resolved_private_ip" };
    }
  }
  return { ok: true, url: staticCheck.url, resolvedIps: records.map((r) => r.address) };
}

export async function fetchWithTimeoutNoRedirect(
  url: string,
  init: RequestInit,
  timeoutMs = 5000,
  fetchImpl: typeof fetch = fetch,
): Promise<Response> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetchImpl(url, {
      ...init,
      redirect: "manual",
      signal: controller.signal,
    });
  } finally {
    clearTimeout(timer);
  }
}
