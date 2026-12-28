#!/usr/bin/env node
// oxlint-disable-next-line effecttsgo/node-builtin-import -- NodeHttpServer.layer requires a node:http server factory with bounded header/request timeouts.
import * as NodeHttp from "node:http";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Command from "effect/cli/Command";
import * as Flag from "effect/cli/Flag";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

const ALLOWED_HEADERS = [
  "authorization",
  "content-type",
  "accept",
  "mcp-protocol-version",
  "mcp-session-id",
];
const REQUEST_LIMIT = 64 * 1024;
const RESPONSE_LIMIT = 2 * 1024 * 1024;
const UNAVAILABLE =
  "Cloud shared sessions are unavailable. Check the gateway configuration and access token.";

type GatewayOptions = {
  upstream: string;
  origins: readonly string[];
  fetcher?: typeof fetch;
  timeoutMs?: number;
  maxRequestBytes?: number;
  maxResponseBytes?: number;
};
type RpcRequest = {
  jsonrpc: "2.0";
  id?: string | number | null;
  method: string;
  params: Record<string, unknown>;
};

class GatewayError extends Schema.TaggedError<GatewayError>()("GatewayError", {
  status: Schema.Number,
  message: Schema.String,
}) {}
const isGatewayError = Schema.is(GatewayError);
const failure = (status: number, message: string) => new GatewayError({ status, message });
const jsonCodec = Schema.fromJsonString(Schema.Unknown);
const decodeJson = Schema.decodeUnknownEffect(jsonCodec);
const encodeJson = Schema.encodeEffect(jsonCodec);

const decodeBody = Effect.fn("relayGateway.decodeBody")(function* (
  body: Uint8Array,
  status: number,
) {
  const text = yield* Effect.try({
    try: () => new TextDecoder("utf-8", { fatal: true }).decode(body),
    catch: () => failure(status, "The shared-session payload must be valid JSON."),
  });
  return yield* decodeJson(text).pipe(
    Effect.mapError(() => failure(status, "The shared-session payload must be valid JSON.")),
  );
});

function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw failure(400, "Expected a JSON-RPC object.");
  return value as Record<string, unknown>;
}

function upstreamUrl(value: string): string {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw failure(400, "Use an HTTPS MCP upstream URL or HTTP loopback for local testing.");
  }
  const loopback = ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname);
  if (
    !(url.protocol === "https:" || (url.protocol === "http:" && loopback)) ||
    url.username ||
    url.password ||
    value.includes("?") ||
    value.includes("#") ||
    /[\u0000-\u0020\u007f]/u.test(value) ||
    value.length > 2_048
  ) {
    throw failure(400, "Use an HTTPS MCP upstream URL without credentials, query, or fragment.");
  }
  return url.toString();
}

function exactOrigin(value: string): string {
  if (value === "t3code://app") return value;
  try {
    const url = new URL(value);
    if (
      (url.protocol === "http:" || url.protocol === "https:") &&
      url.origin === value &&
      !url.username &&
      !url.password &&
      !value.includes("*") &&
      value.length <= 2_048
    )
      return value;
  } catch {
    /* Invalid origins never enter the allowlist. */
  }
  throw failure(
    400,
    "Allow only exact HTTP(S) origins or t3code://app; wildcard and null origins are forbidden.",
  );
}

function limit(value: number | undefined, fallback: number): number {
  if (value === undefined) return fallback;
  if (!Number.isInteger(value) || value < 1 || value > fallback)
    throw failure(400, "Gateway limits must be positive and cannot exceed the defaults.");
  return value;
}

function rpcRequest(value: unknown): RpcRequest {
  const body = object(value);
  const method = body.method;
  const notification = method === "notifications/initialized";
  const id = body.id;
  if (
    body.jsonrpc !== "2.0" ||
    (!notification && id === undefined) ||
    (id !== undefined &&
      id !== null &&
      !(typeof id === "string" && id.length <= 128) &&
      !(typeof id === "number" && Number.isFinite(id)))
  ) {
    throw failure(400, "Expected a JSON-RPC request with a bounded ID.");
  }
  const params = body.params === undefined ? {} : object(body.params);
  if (method === "tools/call") {
    if (params.name !== "search_shared_sessions" && params.name !== "get_shared_session") {
      throw failure(403, "This gateway permits only shared-session search and transcript reads.");
    }
    return {
      jsonrpc: "2.0",
      id,
      method,
      params: { name: params.name, arguments: object(params.arguments ?? {}) },
    };
  }
  if (method === "initialize") return { jsonrpc: "2.0", id, method, params };
  if (notification && id === undefined) return { jsonrpc: "2.0", method, params: {} };
  throw failure(403, "This JSON-RPC method is not permitted by the shared-session gateway.");
}

const readBounded = Effect.fn("relayGateway.readBounded")(function* (
  stream: Stream.Stream<Uint8Array, unknown>,
  max: number,
  status: number,
) {
  const chunks: Uint8Array[] = [];
  let bytes = 0;
  yield* stream.pipe(
    Stream.mapError(() =>
      failure(status === 413 ? 400 : 502, "The shared-session payload could not be read."),
    ),
    Stream.runForEach((chunk) =>
      Effect.suspend(() => {
        bytes += chunk.byteLength;
        if (bytes > max)
          return Effect.fail(
            failure(status, "The shared-session payload exceeded the gateway limit."),
          );
        chunks.push(chunk);
        return Effect.void;
      }),
    ),
  );
  const body = new Uint8Array(bytes);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body;
});

const replyError = (status: number, message: string, headers: Record<string, string>) =>
  HttpServerResponse.jsonUnsafe({ error: message }, { status, headers });

/** A scoped HTTP router layer; it never changes Cloud's authentication or browser policy. */
export function createRelayGateway(options: GatewayOptions) {
  const upstream = upstreamUrl(options.upstream);
  if (options.origins.length === 0 || options.origins.length > 20)
    throw failure(400, "Configure at least one exact allowed frontend origin.");
  const origins = new Set(options.origins.map(exactOrigin));
  const timeoutMs = limit(options.timeoutMs, 15_000);
  const requestLimit = limit(options.maxRequestBytes, REQUEST_LIMIT);
  const responseLimit = limit(options.maxResponseBytes, RESPONSE_LIMIT);
  const forward = Effect.fn("relayGateway.forward")(function* (
    request: HttpServerRequest.HttpServerRequest,
    authorization: string,
    responseHeaders: Record<string, string>,
  ) {
    if (Number(request.headers["content-length"] ?? 0) > requestLimit)
      return yield* failure(413, "The gateway request body is too large.");
    const raw = yield* readBounded(request.stream, requestLimit, 413);
    const parsed = yield* decodeBody(raw, 400);
    const rpc = yield* Effect.try({
      try: () => rpcRequest(parsed),
      catch: (cause) =>
        isGatewayError(cause) ? cause : failure(400, "The gateway request must be valid JSON."),
    });
    const headers: Record<string, string> = {
      authorization,
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
    };
    for (const name of ["mcp-protocol-version", "mcp-session-id"] as const) {
      const value = request.headers[name];
      if (value === undefined) continue;
      if (!/^[A-Za-z0-9_-]{1,128}$/u.test(value))
        return yield* failure(400, "Invalid MCP protocol or session header.");
      headers[name] = value;
    }
    const http = HttpClient.withScope(yield* HttpClient.HttpClient);
    const outgoingBody = yield* encodeJson(rpc).pipe(
      Effect.mapError(() => failure(400, "The gateway request must be valid JSON.")),
    );
    const outgoing = HttpClientRequest.post(upstream).pipe(
      HttpClientRequest.setHeaders(headers),
      HttpClientRequest.bodyText(outgoingBody, "application/json"),
    );
    const result = yield* http.execute(outgoing).pipe(
      Effect.provideService(FetchHttpClient.RequestInit, {
        redirect: "manual",
        credentials: "omit",
        cache: "no-store",
        referrerPolicy: "no-referrer",
      }),
      Effect.provideService(HttpClient.TracerPropagationEnabled, false),
      Effect.provideService(HttpClient.TracerDisabledWhen, () => true),
      Effect.mapError(() => failure(502, UNAVAILABLE)),
    );
    if (result.status < 200 || result.status >= 300)
      return yield* failure(
        result.status === 401 || result.status === 403 ? result.status : 502,
        UNAVAILABLE,
      );
    const sessionId = result.headers["mcp-session-id"];
    if (sessionId && !/^[A-Za-z0-9_-]{1,128}$/u.test(sessionId))
      return yield* failure(502, UNAVAILABLE);
    const returnedHeaders = {
      ...responseHeaders,
      ...(sessionId ? { "mcp-session-id": sessionId } : {}),
    };
    if (
      rpc.method === "notifications/initialized" &&
      (result.status === 202 || result.status === 204)
    )
      return HttpServerResponse.empty({ status: 202, headers: returnedHeaders });
    if (
      result.headers["content-type"]?.split(";", 1)[0]?.trim().toLowerCase() !== "application/json"
    )
      return yield* failure(502, UNAVAILABLE);
    const body = yield* readBounded(result.stream, responseLimit, 502);
    const decoded = yield* decodeBody(body, 502);
    yield* Effect.try({
      try: () => {
        const envelope = object(decoded);
        if (
          envelope.jsonrpc !== "2.0" ||
          envelope.id !== rpc.id ||
          envelope.error !== undefined ||
          object(envelope.result).isError === true
        )
          throw new Error("Invalid Cloud response.");
      },
      catch: () => failure(502, UNAVAILABLE),
    });
    return HttpServerResponse.uint8Array(body, {
      status: 200,
      contentType: "application/json",
      headers: returnedHeaders,
    });
  }, Effect.scoped);

  let handler = Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const headers: Record<string, string> = { "cache-control": "no-store", vary: "Origin" };
    const origin = request.headers.origin;
    if (!origin || !origins.has(origin))
      return replyError(403, "This frontend origin is not allowed by the gateway.", headers);
    headers["access-control-allow-origin"] = origin;
    headers["access-control-expose-headers"] = "Mcp-Session-Id";
    if (request.url !== "/mcp") return replyError(404, "Use the gateway /mcp endpoint.", headers);
    if (request.method === "OPTIONS") {
      const requested = (request.headers["access-control-request-headers"] ?? "")
        .toLowerCase()
        .split(",")
        .map((value) => value.trim())
        .filter(Boolean);
      if (
        request.headers["access-control-request-method"] !== "POST" ||
        requested.some((header) => !ALLOWED_HEADERS.includes(header))
      )
        return replyError(403, "This preflight is not permitted by the gateway.", headers);
      return HttpServerResponse.empty({
        status: 204,
        headers: {
          ...headers,
          "access-control-allow-methods": "POST, OPTIONS",
          "access-control-allow-headers": ALLOWED_HEADERS.join(", "),
          ...(request.headers["access-control-request-private-network"] === "true"
            ? { "access-control-allow-private-network": "true" }
            : {}),
        },
      });
    }
    if (request.method !== "POST")
      return replyError(405, "Only POST and OPTIONS are allowed.", {
        ...headers,
        allow: "POST, OPTIONS",
      });
    const authorization = request.headers.authorization;
    if (
      !authorization ||
      authorization.length > 16_384 ||
      !/^Bearer [A-Za-z0-9._~+/-]+=*$/u.test(authorization)
    )
      return replyError(401, "A bearer access token is required.", {
        ...headers,
        "www-authenticate": 'Bearer realm="agent-relay-gateway"',
      });
    if (
      request.headers["content-type"]?.split(";", 1)[0]?.trim().toLowerCase() !== "application/json"
    )
      return replyError(415, "Use application/json for shared-session requests.", headers);
    return yield* forward(request, authorization, headers).pipe(
      Effect.timeoutOrElse({
        duration: timeoutMs,
        orElse: () => Effect.fail(failure(504, "The shared-session gateway request timed out.")),
      }),
      Effect.catchTags({
        GatewayError: (error) => Effect.succeed(replyError(error.status, error.message, headers)),
      }),
      Effect.catchCause(() => Effect.succeed(replyError(502, UNAVAILABLE, headers))),
    );
  });
  if (options.fetcher)
    handler = handler.pipe(Effect.provideService(FetchHttpClient.Fetch, options.fetcher));
  return Layer.unwrap(
    Effect.map(HttpClient.HttpClient, (client) =>
      HttpRouter.add("*", "*", handler.pipe(Effect.provideService(HttpClient.HttpClient, client))),
    ),
  ).pipe(Layer.provide(FetchHttpClient.layer));
}

export const serveRelayGateway = Effect.fn("relayGateway.serve")(function* (
  options: GatewayOptions & { port: number },
) {
  if (!Number.isInteger(options.port) || options.port < 1 || options.port > 65_535)
    return yield* failure(400, "Use a gateway port between 1 and 65535.");
  const routes = yield* Effect.try({
    try: () => createRelayGateway(options),
    catch: () => failure(400, "The gateway upstream or origin configuration is invalid."),
  });
  yield* Layer.build(
    HttpRouter.serve(routes, { disableLogger: true, disableListenLog: true }).pipe(
      Layer.provideMerge(
        NodeHttpServer.layer(
          () => NodeHttp.createServer({ requestTimeout: 15_000, headersTimeout: 5_000 }),
          { host: "127.0.0.1", port: options.port },
        ),
      ),
      Layer.provide(NodeServices.layer),
    ),
  ).pipe(
    Effect.mapError(() =>
      failure(
        500,
        "The shared-session gateway could not listen on 127.0.0.1. Check the local port.",
      ),
    ),
  );
  yield* Console.log(`Agent Relay shared-session gateway: http://127.0.0.1:${options.port}/mcp`);
  return yield* Effect.never;
}, Effect.scoped);

const command = Command.make(
  "agent-relay-gateway",
  {
    upstream: Flag.String("upstream").pipe(
      Flag.withDescription(
        "Pinned Cloud shared-sessions MCP endpoint; HTTPS, or loopback HTTP for local testing.",
      ),
    ),
    origins: Flag.String("origin").pipe(
      Flag.atLeast(1),
      Flag.withDescription(
        "Exact allowed frontend origin, repeatable; use t3code://app for Desktop.",
      ),
    ),
    port: Flag.Int("port").pipe(
      Flag.withSchema(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 65_535 }))),
      Flag.withDefault(8787),
    ),
  },
  serveRelayGateway,
).pipe(
  Command.withDescription(
    "Serve the read-only Cloud shared-session gateway on 127.0.0.1 until Ctrl-C.",
  ),
);

if (import.meta.main) {
  Command.run(command, { version: "1.0.0" }).pipe(
    Effect.provide(NodeServices.layer),
    NodeRuntime.runMain,
  );
}
