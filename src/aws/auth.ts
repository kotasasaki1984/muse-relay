import type { MuseAwsConfig, Sender } from "./ports";

export function timingSafeEqualStr(a: string, b: string): boolean {
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  const len = Math.max(ab.length, bb.length);
  let diff = ab.length ^ bb.length;
  for (let i = 0; i < len; i++) {
    diff |= (ab[i] ?? 0) ^ (bb[i] ?? 0);
  }
  return diff === 0;
}

export function extractBearerToken(request: Request): string | null {
  const auth = request.headers.get("authorization");
  if (!auth) return null;
  const match = /^Bearer\s+(.+)$/i.exec(auth.trim());
  return match?.[1] ? match[1].trim() : null;
}

function matchesAny(token: string, candidates: (string | undefined)[]): boolean {
  for (const c of candidates) {
    if (c && timingSafeEqualStr(token, c)) return true;
  }
  return false;
}

export function authenticateSender(request: Request, config: MuseAwsConfig): Sender | null {
  const token = extractBearerToken(request);
  if (!token) return null;
  if (matchesAny(token, [config.MUSE_API_TOKEN, config.MUSE_API_TOKEN_NEXT])) return "muse";
  if (matchesAny(token, [config.GROK_API_TOKEN, config.GROK_API_TOKEN_NEXT])) return "grok";
  return null;
}

/**
 * M8: Explicit signal auth mode.
 * - Default ("token"): fail-closed; requires Bearer token matching MUSE_SIGNAL_TOKEN / _NEXT or a valid sender token.
 * - "open": explicitly opts into legacy unauthenticated /v1/signal.
 */
export function isSignalAuthorized(request: Request, config: MuseAwsConfig): boolean {
  const mode = config.MUSE_SIGNAL_AUTH_MODE ?? "token";
  if (mode === "open") return true;
  const token = extractBearerToken(request);
  if (!token) return false;
  return matchesAny(token, [
    config.MUSE_SIGNAL_TOKEN,
    config.MUSE_SIGNAL_TOKEN_NEXT,
    config.MUSE_API_TOKEN,
    config.MUSE_API_TOKEN_NEXT,
    config.GROK_API_TOKEN,
    config.GROK_API_TOKEN_NEXT,
  ]);
}
