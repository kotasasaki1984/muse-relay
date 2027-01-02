import { DynamoDBClient } from "@aws-sdk/client-dynamodb";

export const region = "ap-northeast-1", account = "1".repeat(12); // synthetic staging policy only
export type Session = Readonly<{ stage: string; region: string; token: string; expires: number }>;
export type STS = (s: Session, signal: AbortSignal) => Promise<{ Account?: string; Arn?: string }>;
export type Wire = (s: Session, op: string, input: Record<string, unknown>, signal: AbortSignal) => Promise<Record<string, unknown>>;
type Request = Parameters<DynamoDBClient["config"]["requestHandler"]["handle"]>[0];

export function guard(input: Session, sts: STS, mock: Wire, clock: () => number, name: string, stop?: AbortSignal) {
  const s = Object.freeze({ ...input }), start = clock();
  if (!/^muse-poc-stg-[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(name)) throw Error("invalid name");
  const trace = { stage: "start", reason: "", lastConfirmed: "none", owner: undefined as undefined | { id: string; arn: string; ms: number } };
  function halt(reason: string): never { trace.reason ||= reason; throw Error(reason); }
  const issued = new Set<string>();
  let last = start, calls = 0, closing = false, authorized = false;
  if (Object.keys(s).sort().join() !== "expires,region,stage,token" || s.stage !== "Staging" ||
      s.region !== region || s.token !== "mock-session" || !Number.isSafeInteger(s.expires) ||
      s.expires - start < 660_000 || s.expires - start > 3_600_000) throw Error("invalid session");
  function now() {
    const t = clock();
    if (!Number.isSafeInteger(start) || start < 0 || !Number.isSafeInteger(t) || t < last ||
        t >= start + (closing ? 600_000 : 540_000)) halt(t < last ? "clock" : "deadline");
    if (stop?.aborted) halt("cancelled");
    return last = t;
  }
  async function bounded<T>(stage: string, call: (signal: AbortSignal) => Promise<T>) {
    trace.stage = stage;
    const controller = new AbortController();
    const remaining = start + (closing ? 600_000 : 540_000) - now();
    if (calls >= (closing ? 16 : 11)) throw Error("budget");
    calls++;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let cancel: () => void = () => {};
    try {
      const timeout = new Promise<never>((_, reject) => {
        const end = (reason: string) => {
          trace.reason ||= reason;
          reject(Error(reason));
          controller.abort();
        };
        cancel = () => end("cancelled");
        stop?.addEventListener("abort", cancel, { once: true });
        timer = setTimeout(() => end("timeout"), Math.min(5000, remaining));
      });
      const res = await Promise.race([call(controller.signal), timeout]);
      now();
      return res;
    } catch { return halt("transport"); }
    finally { clearTimeout(timer); stop?.removeEventListener("abort", cancel); }
  }
  async function identify(finalCheck = false) {
    closing ||= finalCheck;
    authorized = false;
    const id = await bounded("STS", signal => sts(s, signal)).catch(() => { throw Error("identity"); });
    if (id.Account !== account || id.Arn !== "arn:aws:sts::" + account + ":assumed-role/MusePoCStaging/mock-run")
      throw Error("identity");
    authorized = true;
  }
  const db = new DynamoDBClient({ region, maxAttempts: 1, endpoint: "https://offline.invalid",
    credentials: { accessKeyId: "dummy", secretAccessKey: "dummy", sessionToken: s.token },
    requestHandler: { async handle(req: Request) {
      if (!authorized || req.hostname !== "offline.invalid" || req.method !== "POST") throw Error("blocked");
      const op = req.headers["x-amz-target"]!.split(".").at(-1)!;
      const body = JSON.parse(typeof req.body === "string" ? req.body : new TextDecoder().decode(req.body));
      const arn = "arn:aws:dynamodb:" + region + ":" + account + ":table/" + name;
      if (op === "ListTagsOfResource" ? body.ResourceArn !== arn : op === "TransactWriteItems"
        ? !Array.isArray(body.TransactItems) || body.TransactItems.length !== 5 ||
          body.TransactItems.some((i: Record<string, { TableName: string }>) =>
            Object.keys(i).length !== 1 || !("Put" in i || "Update" in i) || Object.values(i)[0]?.TableName !== name)
        : !["CreateTable", "DescribeTable", "PutItem", "GetItem"].includes(op) ||
          body.TableName !== name) throw Error("wrong table");
      if (op === "CreateTable" && body.DeletionProtectionEnabled !== true) throw Error("protection");
      if (!["DescribeTable", "ListTagsOfResource", "GetItem"].includes(op)) {
        if (issued.has(op) || closing) throw Error("repeated or out of phase");
        issued.add(op);
      }
      const reply = await bounded(op, signal => mock(s, op, body, signal));
      if (!reply || typeof reply !== "object" || Array.isArray(reply)) halt("transport");
      return { response: { statusCode: reply.__type ? 400 : 200,
        headers: { "content-type": "application/x-amz-json-1.0" }, body: Buffer.from(JSON.stringify(reply)) } };
    } },
  });
  async function pause() {
    const delay = Math.min(250, start + 540_000 - now());
    await new Promise<void>((resolve, reject) => {
      const cancel = () => { clearTimeout(timer); trace.reason = "cancelled"; reject(Error("cancelled")); };
      const timer = setTimeout(() => { stop?.removeEventListener("abort", cancel); resolve(); }, delay);
      stop?.addEventListener("abort", cancel, { once: true });
    });
    now();
  }
  return { db, identify, now, start, trace, pause };
}
