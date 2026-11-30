import handler from "vinext/server/fetch-handler";
import { runWithConnectorBinding } from "../lib/connector-context";
import type { ConnectorBinding } from "../lib/connector-contract.mjs";
import { readNpsPark } from "../lib/nps-source.mjs";
import { handleTrafficGate, isPublicAsset } from "../lib/traffic-gate.mjs";

function noStore(response: Response): Response {
  const headers = new Headers(response.headers);
  headers.set("Cache-Control", "private, no-store");
  headers.set("Referrer-Policy", "no-referrer");
  return new Response(response.body, { status: response.status, statusText: response.statusText, headers });
}

const worker = {
  async fetch(request: Request, env: Cloudflare.Env & { NPS_API_KEY?: string; ASSETS?: { fetch(request: Request): Promise<Response> } }, ctx: ExecutionContext<{ CONNECTORS?: ConnectorBinding }>) {
    const url = new URL(request.url);
    const gateResponse = await handleTrafficGate(request, env);
    if (gateResponse) return gateResponse;
    if (url.pathname === "/api/nps/park") {
      if (request.method !== "GET") return new Response("Method Not Allowed", { status: 405 });
      const parkCode = url.searchParams.get("code") || "";
      const result = await readNpsPark(parkCode, env.NPS_API_KEY);
      return noStore(Response.json(result, {
        status: result.status === "unsupported" ? 400 : 200,
      }));
    }
    if (env.ASSETS && (request.method === "GET" || request.method === "HEAD")) {
      const asset = await env.ASSETS.fetch(request);
      if (asset.status !== 404) return isPublicAsset(url.pathname) ? asset : noStore(asset);
    }
    let binding = ctx.props?.CONNECTORS;
    // Local preview emulates the same request-scoped capability. This branch and
    // the auxiliary service binding are absent from production builds.
    if (import.meta.env.DEV && !binding && env.CONNECTORS) {
      const preview = env.CONNECTORS;
      const expiresAt = Date.now() + 60_000;
      binding = {
        async getContext() {
          if (Date.now() >= expiresAt) return { status: "request_context_expired" };
          return preview.getContext?.() ?? { status: "binding_unavailable" };
        },
        async invoke(connectorId, actionName, args) {
          if (Date.now() >= expiresAt) {
            return { status: "request_context_expired", message: "This request has expired. Please try again." };
          }
          return preview.invoke(connectorId, actionName, args);
        },
      };
    }
    const response = await runWithConnectorBinding(binding, () => handler.fetch(request, env, ctx));
    return isPublicAsset(url.pathname) ? response : noStore(response);
  },
};

export default worker;
