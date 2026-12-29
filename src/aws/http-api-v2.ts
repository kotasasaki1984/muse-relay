export const MAX_HTTP_BODY_BYTES = 256 * 1024;

export interface ApiGatewayHttpEventV2 {
  rawPath: string;
  rawQueryString?: string;
  headers?: Record<string, string | undefined>;
  cookies?: string[];
  body?: string | null;
  isBase64Encoded?: boolean;
  requestContext: {
    http: {
      method: string;
      path: string;
    };
  };
}

export interface ApiGatewayHttpResultV2 {
  statusCode: number;
  headers?: Record<string, string>;
  cookies?: string[];
  body?: string;
  isBase64Encoded?: boolean;
}

export class PayloadTooLargeError extends Error {
  readonly status = 413;
  constructor() {
    super("payload_too_large");
  }
}

export class InvalidRequestEncodingError extends Error {
  readonly status = 400;
  constructor() {
    super("invalid_base64_body");
  }
}

export function fromApiGatewayV2Event(event: ApiGatewayHttpEventV2, publicOrigin: string): Request {
  const origin = new URL(publicOrigin).origin;
  const path = event.rawPath || event.requestContext.http.path || "/";
  const qs = event.rawQueryString ? `?${event.rawQueryString}` : "";
  const url = `${origin}${path}${qs}`;

  const headers = new Headers();
  if (event.headers) {
    for (const [k, v] of Object.entries(event.headers)) {
      if (v !== undefined) headers.append(k, v);
    }
  }
  if (event.cookies && event.cookies.length > 0 && !headers.has("cookie")) {
    headers.set("cookie", event.cookies.join("; "));
  }

  const method = (event.requestContext.http.method || "GET").toUpperCase();
  let body: Uint8Array | undefined;
  if (event.body !== undefined && event.body !== null && method !== "GET" && method !== "HEAD") {
    if (event.isBase64Encoded) {
      try {
        body = new Uint8Array(Buffer.from(event.body, "base64"));
      } catch {
        throw new InvalidRequestEncodingError();
      }
    } else {
      body = new TextEncoder().encode(event.body);
    }
    if (body.byteLength > MAX_HTTP_BODY_BYTES) {
      throw new PayloadTooLargeError();
    }
  }

  return new Request(url, { method, headers, body });
}

export async function toApiGatewayV2Result(response: Response): Promise<ApiGatewayHttpResultV2> {
  const headers: Record<string, string> = {};
  const cookies: string[] = [];

  response.headers.forEach((value, key) => {
    if (key.toLowerCase() === "set-cookie") {
      cookies.push(value);
    } else {
      headers[key] = value;
    }
  });

  if (response.status === 204 || response.status === 304) {
    return {
      statusCode: response.status,
      headers,
      ...(cookies.length > 0 ? { cookies } : {}),
      body: "",
      isBase64Encoded: false,
    };
  }

  const buf = new Uint8Array(await response.arrayBuffer());
  if (buf.byteLength > MAX_HTTP_BODY_BYTES) {
    return {
      statusCode: 500,
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ error: "response_too_large" }),
      isBase64Encoded: false,
    };
  }

  const ct = (headers["content-type"] ?? "").toLowerCase();
  const isText =
    ct === "" ||
    ct.startsWith("text/") ||
    ct.includes("application/json") ||
    ct.includes("application/xml") ||
    ct.includes("+json");

  return {
    statusCode: response.status,
    headers,
    ...(cookies.length > 0 ? { cookies } : {}),
    body: isText ? new TextDecoder().decode(buf) : Buffer.from(buf).toString("base64"),
    isBase64Encoded: !isText,
  };
}
