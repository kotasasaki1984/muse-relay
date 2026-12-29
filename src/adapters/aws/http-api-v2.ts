export const MAX_HTTP_BODY_BYTES = 256 * 1024; // 262,144 bytes (R2)

export interface ApiGatewayHttpEventV2 {
  rawPath: string;
  rawQueryString?: string;
  headers?: Record<string, string | undefined>;
  cookies?: string[];
  body?: string;
  isBase64Encoded?: boolean;
  requestContext: {
    http: {
      method: string;
      path?: string;
    };
    domainName?: string;
  };
}

export interface ApiGatewayHttpResultV2 {
  statusCode: number;
  headers?: Record<string, string>;
  cookies?: string[];
  body?: string;
  isBase64Encoded?: boolean;
}

function base64ToBytes(b64: string): Uint8Array {
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return bytes;
}

function bytesToBase64(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]!);
  return btoa(bin);
}

export function eventV2ToRequest(event: ApiGatewayHttpEventV2, publicOrigin: string): { request: Request; rawBodyBytes: Uint8Array } {
  const origin = new URL(publicOrigin).origin;
  const query = event.rawQueryString ? `?${event.rawQueryString}` : "";
  const url = `${origin}${event.rawPath}${query}`;

  const headers = new Headers();
  for (const [k, v] of Object.entries(event.headers ?? {})) {
    if (v !== undefined) headers.append(k, v);
  }
  if (event.cookies && event.cookies.length > 0 && !headers.has("cookie")) {
    headers.set("cookie", event.cookies.join("; "));
  }

  const method = event.requestContext.http.method.toUpperCase();
  let rawBodyBytes: Uint8Array = new Uint8Array(0);
  if (event.body !== undefined && event.body !== null) {
    rawBodyBytes = event.isBase64Encoded
      ? base64ToBytes(event.body)
      : new TextEncoder().encode(event.body);
  }

  const hasBody = method !== "GET" && method !== "HEAD" && event.body !== undefined;
  const init: RequestInit = { method, headers };
  if (hasBody) {
    init.body = rawBodyBytes.buffer.slice(rawBodyBytes.byteOffset, rawBodyBytes.byteOffset + rawBodyBytes.byteLength) as ArrayBuffer;
  }
  return { request: new Request(url, init), rawBodyBytes };
}

export async function responseToEventV2Result(response: Response, maxResponseBytes = MAX_HTTP_BODY_BYTES): Promise<ApiGatewayHttpResultV2> {
  const headers: Record<string, string> = {};
  const cookies: string[] = [];

  response.headers.forEach((value, key) => {
    if (key.toLowerCase() === "set-cookie") {
      cookies.push(value);
    } else {
      headers[key] = value;
    }
  });
  // Support Headers.getSetCookie() when multiple Set-Cookie headers exist
  if (typeof (response.headers as Headers & { getSetCookie?: () => string[] }).getSetCookie === "function") {
    const sc = (response.headers as Headers & { getSetCookie: () => string[] }).getSetCookie();
    if (sc.length > 0) {
      cookies.length = 0;
      cookies.push(...sc);
    }
  }

  if (response.status === 204 || response.status === 304) {
    return {
      statusCode: response.status,
      headers,
      ...(cookies.length > 0 ? { cookies } : {}),
    };
  }

  const buf = new Uint8Array(await response.arrayBuffer());
  if (buf.byteLength > maxResponseBytes) {
    return {
      statusCode: 500,
      headers: { "content-type": "application/json", "cache-control": "no-store" },
      body: JSON.stringify({ error: "response_too_large" }),
      isBase64Encoded: false,
    };
  }

  const contentType = response.headers.get("content-type") ?? "";
  const isText =
    contentType === "" ||
    contentType.startsWith("text/") ||
    contentType.includes("json") ||
    contentType.includes("xml") ||
    contentType.includes("charset=utf-8");

  return {
    statusCode: response.status,
    headers,
    ...(cookies.length > 0 ? { cookies } : {}),
    body: isText ? new TextDecoder().decode(buf) : bytesToBase64(buf),
    isBase64Encoded: !isText,
  };
}
