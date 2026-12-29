export const MAX_REQUEST_BYTES = 256 * 1024; // 262,144 bytes (R2)

export class RelayError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    public readonly category?: string,
  ) {
    super(code);
  }

  toJSON() {
    return this.category ? { error: this.code, category: this.category } : { error: this.code };
  }
}

export function json(data: unknown, status = 200, extraHeaders?: Record<string, string>): Response {
  const headers: Record<string, string> = { "Cache-Control": "no-store", ...extraHeaders };
  return Response.json(data, { status, headers });
}

export function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export async function readJson(request: Request, maxBytes = MAX_REQUEST_BYTES): Promise<unknown> {
  let bytes: Uint8Array;
  try {
    bytes = new Uint8Array(await request.arrayBuffer());
  } catch {
    throw new RelayError(400, "invalid_json");
  }
  if (bytes.byteLength > maxBytes) {
    throw new RelayError(413, "payload_too_large");
  }
  try {
    return JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(bytes));
  } catch {
    throw new RelayError(400, "invalid_json");
  }
}
