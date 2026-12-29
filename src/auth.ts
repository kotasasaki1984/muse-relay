import type { MuseConfig } from "./core/ports";
import type { Sender } from "./types";

const encoder = new TextEncoder();

export function timingSafeEqual(left: string, right: string): boolean {
  const a = encoder.encode(left);
  const b = encoder.encode(right);
  let difference = a.length ^ b.length;
  for (let i = 0; i < Math.max(a.length, b.length); i++) {
    difference |= (a[i] ?? 0) ^ (b[i] ?? 0);
  }
  return difference === 0;
}

function bearer(headers: Headers): string | undefined {
  return /^Bearer +([^\s,]+)$/i.exec(headers.get("Authorization") ?? "")?.[1];
}

function matchesAny(token: string | undefined, ...secrets: (string | undefined)[]): boolean {
  if (!token) return false;
  let matched = false;
  for (const secret of secrets) {
    if (secret && timingSafeEqual(token, secret)) matched = true;
  }
  return matched;
}

/**
 * Supports single-value keys plus optional *_NEXT secondary keys for zero-downtime rotation (R15).
 */
export function relayRole(headers: Headers, config: Pick<MuseConfig, "GROK_RELAY_KEY" | "GROK_RELAY_KEY_NEXT" | "MUSE_CONNECTOR_KEY" | "MUSE_CONNECTOR_KEY_NEXT">): Sender | undefined {
  const token = bearer(headers);
  const grok = matchesAny(token, config.GROK_RELAY_KEY, config.GROK_RELAY_KEY_NEXT);
  const muse = matchesAny(token, config.MUSE_CONNECTOR_KEY, config.MUSE_CONNECTOR_KEY_NEXT);
  if (grok !== muse) return grok ? "grok" : "muse";
}

export function signalAuthorized(headers: Headers, config: Pick<MuseConfig, "MUSE_SIGNAL_TOKEN" | "MUSE_SIGNAL_TOKEN_NEXT">): boolean {
  if (!config.MUSE_SIGNAL_TOKEN && !config.MUSE_SIGNAL_TOKEN_NEXT) return true;
  const token = bearer(headers);
  return matchesAny(token, config.MUSE_SIGNAL_TOKEN, config.MUSE_SIGNAL_TOKEN_NEXT);
}
