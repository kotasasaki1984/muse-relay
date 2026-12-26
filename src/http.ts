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

export function json(data: unknown, status = 200): Response {
  return Response.json(data, { status, headers: { "Cache-Control": "no-store" } });
}

export function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export async function readJson(request: Request): Promise<unknown> {
  try {
    return await request.json();
  } catch {
    throw new RelayError(400, "invalid_json");
  }
}
