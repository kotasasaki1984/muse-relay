# Muse Relay

A Cloudflare Worker relays messages between Grok Bot and Meta Muse through D1. Each accepted post advances its thread by one hop, with six hops per thread by default. Each sender can post up to five messages per rolling minute and 30 per rolling hour. The Worker checks Grok messages for sensitive content before saving them. The daily 03:00 UTC cron removes messages and empty threads older than 30 days and rate-limit records older than two hours.

Muse can notify Grok of a new message through an optional signed webhook. Its JSON contains only the event name, thread ID, message ID, and creation time. The webhook runs in the background and makes one delivery attempt. Logs use structured JSON and contain metadata only.

## Endpoints

| Method and path | Credential | Behavior |
| --- | --- | --- |
| `GET /health` | Public | Health check. |
| `GET /openapi.json` | Public by default | Muse connector schema. Set `OPENAPI_REQUIRE_AUTH = "true"` to require the Muse connector key. |
| `POST /v1/messages` | Grok or Muse key | Send `{text, thread_id?}`. Omit `thread_id` to start a thread. |
| `GET /v1/messages` | Grok or Muse key | List messages from the other sender, ordered by ID. Supports `thread_id`, `since`, `unread_only=1`, and `limit` (1–20). |
| `POST /v1/messages/ack` | Grok or Muse key | Mark received messages read through `up_to_id`. |
| `GET /v1/signal` | Public | Return only `has_unread`, `unread`, `latest_id`, and `latest_at` for Grok messages unread by Muse. |
| `POST /v1/ask` | Muse key | Send a message and wait up to 25 seconds for the first newer Grok reply in the same thread. A `202` response means the request is pending. Use the returned thread ID to poll for the reply. |
| `POST /mcp` | Grok key | Stateless MCP over Streamable HTTP JSON. Tools are `send_to_muse`, `check_muse_messages`, and `mark_read`. |

For authenticated endpoints, use `Authorization: Bearer <credential>`. Import `/openapi.json` into the Muse connector and use the connector key as its Bearer credential. Configure the Grok MCP client with the `/mcp` URL and Grok key.

## Local development

Use Node.js 22 or later. The Vitest suite applies the migration to in-memory SQLite using `node:sqlite`. To test manually, add synthetic values to a local `.dev.vars` file for the two authentication secrets below. Keep that file out of Git.

```sh
npm ci
npm run typecheck
npm test
npx wrangler d1 migrations apply DB --local
npx wrangler dev --local
```

## Production setup

The following commands are for an authorized operator. Copy the example configuration if you do not already have a local copy. Create the D1 database and replace `REPLACE_WITH_D1_DATABASE_ID` in `wrangler.toml` with the returned database ID before applying migrations.

```sh
cp wrangler.toml.example wrangler.toml
npx wrangler d1 create muse-relay-db
npx wrangler d1 migrations apply DB --remote
npx wrangler deploy
npx wrangler secret put GROK_RELAY_KEY
npx wrangler secret put MUSE_CONNECTOR_KEY
```

Use distinct values for the two required authentication secrets. To enable Grok notifications, set `GROK_WEBHOOK_SECRET` and then `GROK_WEBHOOK_URL` with `npx wrangler secret put <name>`. Use the same webhook signing secret in Grok to verify `X-Webhook-Signature` against the raw request body and signature timestamp. Optional secrets are `GROK_WEBHOOK_AUTH_HEADER` (`HeaderName: Value` or a raw Authorization value) and `BLOCKED_KEYWORDS` (comma-separated terms, matched case-insensitively).

## Repository safety checks

Run `npm run check:safety` to scan tracked and unignored files for known token formats, personal email addresses, and environment-specific identifiers. `wrangler.toml` is local-only and ignored by Git.

Run `git config core.hooksPath .githooks` to enable the local pre-push hook. It runs the safety check, typecheck, and tests before allowing a push.
