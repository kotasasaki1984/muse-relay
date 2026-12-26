import type { Env, Sender } from "./types";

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

function matches(token: string | undefined, secret: string | undefined): boolean {
  return !!token && !!secret && timingSafeEqual(token, secret);
}

export function relayRole(headers: Headers, env: Env): Sender | undefined {
  const token = bearer(headers);
  const grok = matches(token, env.GROK_RELAY_KEY);
  const muse = matches(token, env.MUSE_CONNECTOR_KEY);
  if (grok !== muse) return grok ? "grok" : "muse";
}
