import { fetchAndEnqueue } from "./connectors/ir-rss";
import { renderDashboard } from "./dashboard";
import type { Env, RawIngestMessage } from "./env";
import { processMessage } from "./pipeline/process";

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    // Manual trigger for verification -- see docs/DEPLOYMENT.md and
    // cloudflare/README.md "Verification" section. Not authenticated;
    // fine for this stage, revisit before this is anything but a
    // personal proof-of-life deployment.
    if (url.pathname === "/__test/run-connector" && request.method === "POST") {
      const result = await fetchAndEnqueue(env);
      return Response.json(result);
    }

    if (url.pathname === "/") {
      const html = await renderDashboard(env);
      return new Response(html, { headers: { "Content-Type": "text/html; charset=utf-8" } });
    }

    return new Response("Not found. See / for the dashboard.", { status: 404 });
  },

  async scheduled(_controller: ScheduledController, env: Env, ctx: ExecutionContext): Promise<void> {
    ctx.waitUntil(
      fetchAndEnqueue(env)
        .then((result) => console.log("connector run", result))
        .catch((error) => console.error("connector run failed", error)),
    );
  },

  async queue(batch: MessageBatch<RawIngestMessage>, env: Env): Promise<void> {
    for (const msg of batch.messages) {
      try {
        await processMessage(msg.body, env);
        msg.ack();
      } catch (error) {
        console.error("processing failed", error);
        msg.retry({ delaySeconds: 60 });
      }
    }
  },
} satisfies ExportedHandler<Env, RawIngestMessage>;
