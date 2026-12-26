import type { Env } from "./types";

interface WebhookEvent {
  thread_id: string;
  message_id: number;
  created_at: string;
}

export async function notifyGrok(
  env: Env,
  message: WebhookEvent,
  fetchImpl: typeof fetch,
): Promise<void> {
  if (!env.GROK_WEBHOOK_URL) return;

  try {
    if (!env.GROK_WEBHOOK_SECRET) throw new Error();
    const rawBody = JSON.stringify({ event: "muse.message.created", ...message });
    const timestamp = Math.floor(Date.parse(message.created_at) / 1000);
    const encoder = new TextEncoder();
    const key = await crypto.subtle.importKey(
      "raw", encoder.encode(env.GROK_WEBHOOK_SECRET), { name: "HMAC", hash: "SHA-256" }, false, ["sign"],
    );
    const signature = new Uint8Array(
      await crypto.subtle.sign("HMAC", key, encoder.encode(`${timestamp}.${rawBody}`)),
    );
    const hex = Array.from(signature, byte => byte.toString(16).padStart(2, "0")).join("");

    const headers = new Headers();
    const auth = env.GROK_WEBHOOK_AUTH_HEADER;
    if (auth) {
      const colon = auth.indexOf(":");
      if (colon === -1) headers.set("Authorization", auth.trim());
      else headers.set(auth.slice(0, colon).trim(), auth.slice(colon + 1).trim());
    }
    headers.set("Content-Type", "application/json");
    headers.set("X-Webhook-Signature", `t=${timestamp},v1=${hex}`);

    const response = await fetchImpl(env.GROK_WEBHOOK_URL, {
      method: "POST", body: rawBody, headers, redirect: "manual",
    });
    const redirected = response.status >= 300 && response.status < 400;
    if (redirected || !response.ok) {
      console.warn(JSON.stringify(
        redirected
          ? { event: "webhook_failed", status: response.status, reason: "redirect" }
          : { event: "webhook_failed", status: response.status },
      ));
    }
  } catch (error) {
    console.warn(JSON.stringify({
      event: "webhook_failed",
      error: error instanceof Error ? error.name : "unknown",
    }));
  }
}
