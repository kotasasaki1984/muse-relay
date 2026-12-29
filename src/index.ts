import { D1MuseRepository } from "./adapters/cloudflare/d1-repository";
import { createCoreApp } from "./core/app";
import { processOutboxBatch } from "./core/outbox";
import { cleanup } from "./relay";
import type { AppOptions, Env } from "./types";

export type { AppOptions, Env } from "./types";

export function createApp(options: AppOptions = {}) {
  const now = options.now ?? (() => new Date());
  const fetchImpl = options.fetchImpl ?? ((...args: Parameters<typeof fetch>) => fetch(...args));
  const core = createCoreApp(options);

  return {
    async fetch(request: Request, env: Env, ctx: Pick<ExecutionContext, "waitUntil">): Promise<Response> {
      const repo = new D1MuseRepository(env.DB);
      return core.handleRequest(request, {
        repo,
        config: env,
        scheduleBackground: (task) => ctx.waitUntil(task),
      });
    },

    async scheduled(_controller: ScheduledController, env: Env, ctx: Pick<ExecutionContext, "waitUntil">) {
      const repo = new D1MuseRepository(env.DB);
      const task = (async () => {
        await processOutboxBatch(repo, env, fetchImpl, now, { limit: 50 });
        await cleanup(repo, now());
      })();
      ctx.waitUntil(task);
      await task;
    },
  };
}

export default createApp() satisfies ExportedHandler<Env>;
