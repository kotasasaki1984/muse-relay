import { createCoreApp, type CoreAppOptions } from "../../core/app";
import type { MuseConfig, MuseRepository, OutboxNotifier, SecretProvider } from "../../core/ports";
import { type ApiGatewayHttpEventV2, type ApiGatewayHttpResultV2, eventV2ToRequest, MAX_HTTP_BODY_BYTES, responseToEventV2Result } from "./http-api-v2";

export interface LambdaHandlerDeps {
  repo: MuseRepository;
  secretProvider: SecretProvider;
  publicOrigin: string;
  outboxNotifier: OutboxNotifier;
  staticConfig?: Partial<MuseConfig>;
  appOptions?: CoreAppOptions;
}

export function createLambdaHandler(deps: LambdaHandlerDeps) {
  const core = createCoreApp({
    requestBudgetMs: 25_000,
    ...deps.appOptions,
  });

  return async function handler(event: ApiGatewayHttpEventV2): Promise<ApiGatewayHttpResultV2> {
    const { request, rawBodyBytes } = eventV2ToRequest(event, deps.publicOrigin);
    if (rawBodyBytes.byteLength > MAX_HTTP_BODY_BYTES) {
      return {
        statusCode: 413,
        headers: { "content-type": "application/json", "cache-control": "no-store" },
        body: JSON.stringify({ error: "payload_too_large" }),
        isBase64Encoded: false,
      };
    }

    const secrets = await deps.secretProvider.load();
    const config: MuseConfig = {
      ...deps.staticConfig,
      GROK_RELAY_KEY: secrets.GROK_RELAY_KEY ?? "",
      GROK_RELAY_KEY_NEXT: secrets.GROK_RELAY_KEY_NEXT,
      MUSE_CONNECTOR_KEY: secrets.MUSE_CONNECTOR_KEY ?? "",
      MUSE_CONNECTOR_KEY_NEXT: secrets.MUSE_CONNECTOR_KEY_NEXT,
      MUSE_SIGNAL_TOKEN: secrets.MUSE_SIGNAL_TOKEN,
      MUSE_SIGNAL_TOKEN_NEXT: secrets.MUSE_SIGNAL_TOKEN_NEXT,
      GROK_WEBHOOK_URL: secrets.GROK_WEBHOOK_URL ?? deps.staticConfig?.GROK_WEBHOOK_URL,
      GROK_WEBHOOK_SECRET: secrets.GROK_WEBHOOK_SECRET,
      GROK_WEBHOOK_AUTH_HEADER: secrets.GROK_WEBHOOK_AUTH_HEADER,
      BLOCKED_KEYWORDS: secrets.BLOCKED_KEYWORDS ?? deps.staticConfig?.BLOCKED_KEYWORDS,
      PUBLIC_ORIGIN: deps.publicOrigin,
    };

    const response = await core.handleRequest(request, {
      repo: deps.repo,
      config,
      outboxNotifier: deps.outboxNotifier,
    });
    return responseToEventV2Result(response);
  };
}
