import { createMuseAwsApp } from "./app";
import {
  type ApiGatewayHttpEventV2,
  type ApiGatewayHttpResultV2,
  fromApiGatewayV2Event,
  InvalidRequestEncodingError,
  PayloadTooLargeError,
  toApiGatewayV2Result,
} from "./http-api-v2";
import { PgMuseRepository } from "./pg-repository";
import type { MuseAwsConfig, MuseRepository, OutboxNotifier, SecretProvider, SignalAuthMode, WriteMode } from "./ports";
import { createAwsSsmFetcher, createDsqlPgClient, createSqsOutboxNotifier } from "./runtime";
import { SsmSecretProvider } from "./ssm-secrets";

export interface ApiLambdaDeps {
  repo: MuseRepository;
  secretProvider: SecretProvider;
  publicOrigin: string;
  outboxNotifier: OutboxNotifier;
  staticConfig?: Partial<MuseAwsConfig>;
  now?: () => Date;
  sleep?: (ms: number) => Promise<void>;
}

export function createMuseApiLambdaHandler(deps: ApiLambdaDeps) {
  return async function handleApiEvent(event: ApiGatewayHttpEventV2): Promise<ApiGatewayHttpResultV2> {
    // R4: Capture requestStartMs BEFORE SSM fetch so /v1/ask 20s budget includes secret fetch time!
    const requestStartMs = (deps.now ? deps.now() : new Date()).getTime();

    let request: Request;
    try {
      request = fromApiGatewayV2Event(event, deps.publicOrigin);
    } catch (err) {
      if (err instanceof PayloadTooLargeError) {
        return { statusCode: 413, headers: { "content-type": "application/json" }, body: JSON.stringify({ error: "payload_too_large" }) };
      }
      if (err instanceof InvalidRequestEncodingError) {
        return { statusCode: 400, headers: { "content-type": "application/json" }, body: JSON.stringify({ error: "invalid_request" }) };
      }
      return { statusCode: 400, headers: { "content-type": "application/json" }, body: JSON.stringify({ error: "bad_request" }) };
    }

    const secrets = await deps.secretProvider.getSecrets(requestStartMs);
    const config: MuseAwsConfig = {
      ...deps.staticConfig,
      ...secrets,
      PUBLIC_ORIGIN: deps.publicOrigin,
    };

    const app = createMuseAwsApp({
      repo: deps.repo,
      config,
      outboxNotifier: deps.outboxNotifier,
      now: deps.now,
      sleep: deps.sleep,
      requestStartMs,
    });

    const response = await app(request);
    return toApiGatewayV2Result(response);
  };
}

// Lazy singleton runtime for real AWS Lambda execution (M1)
let cachedHandler: ((event: ApiGatewayHttpEventV2) => Promise<ApiGatewayHttpResultV2>) | null = null;

function getRuntimeHandler() {
  if (cachedHandler) return cachedHandler;
  const region = process.env.AWS_REGION ?? "ap-northeast-1";
  const prefix = process.env.SSM_PREFIX ?? "/relay/muse-relay/stg";
  const publicOrigin = process.env.PUBLIC_ORIGIN;
  if (!publicOrigin) throw new Error("PUBLIC_ORIGIN env var is required");
  const dsqlEndpoint = process.env.DSQL_ENDPOINT;
  if (!dsqlEndpoint) throw new Error("DSQL_ENDPOINT env var is required");
  const queueUrl = process.env.OUTBOX_QUEUE_URL;
  if (!queueUrl) throw new Error("OUTBOX_QUEUE_URL env var is required");

  const db = createDsqlPgClient({
    endpoint: dsqlEndpoint,
    dbUser: process.env.DSQL_DB_USER ?? "relay_app",
    region,
    roleMode: "runtime",
    ssl: true,
  });

  // M7: API role only requests API auth + signal + webhook URL parameters
  const secretProvider = new SsmSecretProvider({
    parameterMap: {
      MUSE_API_TOKEN: `${prefix}/MUSE_API_TOKEN`,
      MUSE_API_TOKEN_NEXT: `${prefix}/MUSE_API_TOKEN_NEXT`,
      GROK_API_TOKEN: `${prefix}/GROK_API_TOKEN`,
      GROK_API_TOKEN_NEXT: `${prefix}/GROK_API_TOKEN_NEXT`,
      MUSE_SIGNAL_TOKEN: `${prefix}/MUSE_SIGNAL_TOKEN`,
      MUSE_SIGNAL_TOKEN_NEXT: `${prefix}/MUSE_SIGNAL_TOKEN_NEXT`,
      GROK_WEBHOOK_URL: `${prefix}/GROK_WEBHOOK_URL`,
    },
    requiredKeys: ["MUSE_API_TOKEN", "GROK_API_TOKEN"],
    fetcher: createAwsSsmFetcher(region),
  });

  cachedHandler = createMuseApiLambdaHandler({
    repo: new PgMuseRepository(db),
    secretProvider,
    publicOrigin,
    outboxNotifier: createSqsOutboxNotifier(region, queueUrl),
    staticConfig: {
      WRITE_MODE: (process.env.WRITE_MODE as WriteMode | undefined) ?? "writable",
      MUSE_SIGNAL_AUTH_MODE: (process.env.MUSE_SIGNAL_AUTH_MODE as SignalAuthMode | undefined) ?? "token",
      WEBHOOK_ALLOWED_HOSTS: process.env.WEBHOOK_ALLOWED_HOSTS ?? "",
      SIGNAL_MINIMAL: process.env.SIGNAL_MINIMAL,
    },
  });
  return cachedHandler;
}

export async function handler(event: ApiGatewayHttpEventV2): Promise<ApiGatewayHttpResultV2> {
  return getRuntimeHandler()(event);
}
