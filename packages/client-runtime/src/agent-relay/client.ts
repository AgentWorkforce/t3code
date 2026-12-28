export type SharedSession = {
  source: string;
  sessionId: string;
  title: string;
  project: string | null;
  excerpt: string;
};

export type SharedEvent = { id: string; role: string; content: string; timestamp: string };
export type Page<T> = { items: T[]; nextCursor: string | null };
export type RelayChannel = { name: string };
export type RelayMessage = { id: string; agentName: string; text: string; createdAt: string };
export type RelaySenderStatus =
  | "read-only"
  | "unverified"
  | "verifying"
  | "verified"
  | "workspace-mismatch"
  | "unavailable";
export type VerifiedRelaySender = Readonly<{ id: string; name: string; workspaceId: string }>;
type SessionIdentity = Pick<SharedSession, "source" | "sessionId">;
type Fetcher = typeof fetch;
type JsonRecord = Record<string, unknown>;

const REQUEST_TIMEOUT_MS = 15_000;
const MAX_RESPONSE_BYTES = 2 * 1024 * 1024;
const INVALID_RESPONSE = "Agent Relay returned an unsupported response.";
const READ_ONLY_SEND = "This Relaycast connection is read-only. Add a send token to post.";
const SENDER_UNVERIFIED =
  "The Relaycast sender could not be verified. Sending is disabled; check the connection tokens.";
const SENDER_WORKSPACE_MISMATCH =
  "The Relaycast read and send tokens do not identify the same workspace. Sending is disabled.";

type SenderVerification = {
  controller: AbortController;
  promise: Promise<VerifiedRelaySender>;
  waiters: number;
  settled: boolean;
};

class SenderWorkspaceMismatch extends Schema.TaggedError<SenderWorkspaceMismatch>()(
  "SenderWorkspaceMismatch",
  { message: Schema.String },
) {}
const isSenderWorkspaceMismatch = Schema.is(SenderWorkspaceMismatch);

function record(value: unknown): JsonRecord {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(INVALID_RESPONSE);
  }
  return value as JsonRecord;
}

function string(value: unknown, max: number, allowEmpty = false): string {
  if (typeof value !== "string" || value.length > max || (!allowEmpty && !value.trim())) {
    throw new Error(INVALID_RESPONSE);
  }
  return value;
}

function nullableString(value: unknown, max: number): string | null {
  return value === null ? null : string(value, max, true);
}

function timestamp(value: unknown): string {
  const text = string(value, 64);
  if (!Number.isFinite(Date.parse(text))) throw new Error(INVALID_RESPONSE);
  return text;
}

function cursor(value: unknown): string | null {
  return value === null ? null : string(value, 4_096);
}

function array(value: unknown, max: number): unknown[] {
  if (!Array.isArray(value) || value.length > max) throw new Error(INVALID_RESPONSE);
  return value;
}

function inputText(value: string, max: number, label: string): string {
  if (
    typeof value !== "string" ||
    !value.trim() ||
    value.length > max ||
    /[\u0000-\u001f\u007f]/u.test(value)
  ) {
    throw new Error(`Enter a valid ${label}.`);
  }
  return value.trim();
}

/** Validate before credentials can be sent to a user-selected service or proxy. */
export function validateRelayEndpoint(value: string): string {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new Error("Enter an HTTPS endpoint or an HTTP loopback endpoint.");
  }
  const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  if (
    !(url.protocol === "https:" || (url.protocol === "http:" && loopback)) ||
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    value.includes("?") ||
    value.includes("#") ||
    value.length > 2_048 ||
    /[\u0000-\u001f\u007f]/u.test(value)
  ) {
    throw new Error(
      "Enter an HTTPS endpoint or an HTTP loopback endpoint without credentials, query, or fragment.",
    );
  }
  return url.toString().replace(/\/$/u, "");
}

function credential(value: string): string {
  if (typeof value !== "string" || !value.trim() || value.length > 16_384 || /\s/u.test(value)) {
    throw new Error("Enter a valid connection token.");
  }
  return value;
}

/** Includes body consumption in the deadline and never surfaces fetch/server error text. */
async function request(
  fetcher: Fetcher,
  url: string,
  options: RequestInit,
  signal?: AbortSignal,
): Promise<{ body: unknown; headers: Headers }> {
  const controller = new AbortController();
  const abort = () => controller.abort();
  if (signal?.aborted) controller.abort();
  signal?.addEventListener("abort", abort, { once: true });
  // oxlint-disable-next-line effecttsgo/global-timers -- This browser fetch adapter owns its abort deadline and clears the timer in finally without an Effect runtime.
  const timeout = setTimeout(abort, REQUEST_TIMEOUT_MS);
  try {
    if (controller.signal.aborted) throw new Error("aborted");
    const response = await fetcher(url, {
      ...options,
      signal: controller.signal,
      cache: "no-store",
      redirect: "error",
      credentials: "omit",
      referrerPolicy: "no-referrer",
    });
    if (!response.ok) {
      if (response.status === 401 || response.status === 403) {
        throw new Error(
          "Agent Relay denied this connection. Check the endpoint and token permissions.",
        );
      }
      throw new Error("Agent Relay is temporarily unavailable. Try again.");
    }
    if (response.status === 202 || response.status === 204) {
      return { body: null, headers: response.headers };
    }
    const reader = response.body?.getReader();
    if (!reader) throw new Error(INVALID_RESPONSE);
    const chunks: Uint8Array[] = [];
    let bytes = 0;
    try {
      while (true) {
        const chunk = await reader.read();
        if (chunk.done) break;
        bytes += chunk.value.byteLength;
        if (bytes > MAX_RESPONSE_BYTES) {
          await reader.cancel();
          throw new Error(INVALID_RESPONSE);
        }
        chunks.push(chunk.value);
      }
    } finally {
      reader.releaseLock();
    }
    const joined = new Uint8Array(bytes);
    let offset = 0;
    for (const chunk of chunks) {
      joined.set(chunk, offset);
      offset += chunk.byteLength;
    }
    let body: unknown;
    try {
      body = JSON.parse(new TextDecoder().decode(joined));
    } catch {
      throw new Error(INVALID_RESPONSE);
    }
    return { body, headers: response.headers };
  } catch (error) {
    if (controller.signal.aborted) {
      // oxlint-disable-next-line eslint/preserve-caught-error -- Fetch causes can retain token-bearing request data; expose only the fixed cancellation or timeout message.
      throw new Error(
        signal?.aborted ? "Agent Relay request cancelled." : "Agent Relay request timed out.",
      );
    }
    if (
      error instanceof Error &&
      [
        INVALID_RESPONSE,
        "Agent Relay denied this connection. Check the endpoint and token permissions.",
        "Agent Relay is temporarily unavailable. Try again.",
      ].includes(error.message)
    )
      throw error;
    // oxlint-disable-next-line eslint/preserve-caught-error -- Fetch causes can retain token-bearing request data; the public connection error must not preserve that cause.
    throw new Error("Could not reach Agent Relay. Check the connection and proxy configuration.");
  } finally {
    clearTimeout(timeout);
    signal?.removeEventListener("abort", abort);
  }
}

function toolEvent(value: unknown) {
  const row = record(value);
  return {
    source: string(row.source, 128),
    sessionId: string(row.session_id, 512),
    id: string(row.event_id, 1_024),
    title: nullableString(row.task_title, 4_096),
    project: nullableString(row.project_id, 2_048),
    content: nullableString(row.content, 5_024) ?? "",
    timestamp: timestamp(row.timestamp),
    role:
      row.actor_role === undefined || row.actor_role === null
        ? "unknown"
        : string(row.actor_role, 128),
  };
}

export class CloudSessionsClient {
  private readonly endpoint: string;
  private readonly token: string;
  private readonly fetcher: Fetcher;
  private sessionId: string | null = null;
  private protocolVersion = "2025-03-26";
  private initialized = false;
  private requestId = 0;

  constructor(endpoint: string, token: string, fetcher: Fetcher = fetch) {
    this.endpoint = validateRelayEndpoint(endpoint);
    this.token = credential(token);
    this.fetcher = fetcher;
  }

  private async rpc(
    method: string,
    params: JsonRecord,
    signal?: AbortSignal,
    notification = false,
  ) {
    const id = ++this.requestId;
    const headers: Record<string, string> = {
      Authorization: `Bearer ${this.token}`,
      "Content-Type": "application/json",
      Accept: "application/json, text/event-stream",
      "MCP-Protocol-Version": this.protocolVersion,
    };
    if (this.sessionId) headers["Mcp-Session-Id"] = this.sessionId;
    const response = await request(
      this.fetcher,
      this.endpoint,
      {
        method: "POST",
        headers,
        body: JSON.stringify({ jsonrpc: "2.0", ...(notification ? {} : { id }), method, params }),
      },
      signal,
    );
    if (notification) return { result: {}, headers: response.headers };
    const envelope = record(response.body);
    if (envelope.jsonrpc !== "2.0" || envelope.id !== id || envelope.error !== undefined) {
      throw new Error(INVALID_RESPONSE);
    }
    return { result: record(envelope.result), headers: response.headers };
  }

  private async initialize(signal?: AbortSignal) {
    if (this.initialized) return;
    const response = await this.rpc(
      "initialize",
      {
        protocolVersion: this.protocolVersion,
        capabilities: {},
        clientInfo: { name: "t3-agent-relay", version: "1.0.0" },
      },
      signal,
    );
    const version = string(response.result.protocolVersion, 64);
    if (!["2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"].includes(version)) {
      throw new Error(INVALID_RESPONSE);
    }
    const sessionId = response.headers.get("Mcp-Session-Id");
    if (!sessionId || !/^[A-Za-z0-9_-]{1,128}$/u.test(sessionId)) {
      throw new Error("The Agent Relay proxy must expose the Mcp-Session-Id response header.");
    }
    this.protocolVersion = version;
    this.sessionId = sessionId;
    await this.rpc("notifications/initialized", {}, signal, true);
    this.initialized = true;
  }

  private async tool(name: string, args: JsonRecord, signal?: AbortSignal) {
    await this.initialize(signal);
    const { result } = await this.rpc("tools/call", { name, arguments: args }, signal);
    if (result.isError === true) {
      throw new Error(
        "Agent Relay could not read these shared sessions. Check access and try again.",
      );
    }
    return record(result.structuredContent);
  }

  async search(
    query: string,
    nextCursor?: string,
    signal?: AbortSignal,
  ): Promise<Page<SharedSession>> {
    const text = inputText(query, 500, "search query");
    const args: JsonRecord = { query: text, limit: 20, max_content: 1_200 };
    if (nextCursor !== undefined) args.cursor = inputText(nextCursor, 4_096, "page cursor");
    const body = await this.tool("search_shared_sessions", args, signal);
    const sessions = new Map<string, SharedSession>();
    for (const value of array(body.matches, 20)) {
      const event = toolEvent(value);
      const key = JSON.stringify([event.source, event.sessionId]);
      if (!sessions.has(key))
        sessions.set(key, {
          source: event.source,
          sessionId: event.sessionId,
          title: event.title || event.sessionId,
          project: event.project,
          excerpt: event.content,
        });
    }
    return { items: [...sessions.values()], nextCursor: cursor(body.next_cursor) };
  }

  async transcript(
    identity: SessionIdentity,
    nextCursor?: string,
    signal?: AbortSignal,
  ): Promise<Page<SharedEvent>> {
    const sessionId = inputText(identity.sessionId, 512, "session ID");
    const source = inputText(identity.source, 128, "session source");
    const args: JsonRecord = {
      session_id: sessionId,
      source,
      limit: 50,
      order: "asc",
      max_content: 4_000,
    };
    if (nextCursor !== undefined) args.cursor = inputText(nextCursor, 4_096, "page cursor");
    const body = await this.tool("get_shared_session", args, signal);
    if (body.session_id !== sessionId || body.source !== source) {
      throw new Error("Agent Relay returned a different session. Its transcript was not opened.");
    }
    const items = array(body.events, 50).map((value) => {
      const event = toolEvent(value);
      if (event.sessionId !== sessionId || event.source !== source) {
        throw new Error("Agent Relay returned a different session. Its transcript was not opened.");
      }
      return { id: event.id, role: event.role, content: event.content, timestamp: event.timestamp };
    });
    return { items, nextCursor: cursor(body.next_cursor) };
  }
}

export class RelaycastClient {
  private readonly endpoint: string;
  private readonly readToken: string;
  private readonly sendToken: string | null;
  private readonly fetcher: Fetcher;
  private verification: SenderVerification | null = null;
  private sender: VerifiedRelaySender | null = null;
  private pinnedWorkspaceId: string | null = null;
  private status: RelaySenderStatus;

  constructor(endpoint: string, readToken: string, sendToken = "", fetcher: Fetcher = fetch) {
    this.endpoint = validateRelayEndpoint(endpoint);
    this.readToken = credential(readToken);
    let parsedSendToken: string | null = null;
    if (sendToken) {
      try {
        parsedSendToken = credential(sendToken);
      } catch {
        /* Invalid sender credentials do not disable authorized reads. */
      }
    }
    this.sendToken = parsedSendToken;
    this.fetcher = fetcher;
    this.status = this.sendToken ? "unverified" : sendToken ? "unavailable" : "read-only";
  }

  get canSend(): boolean {
    return this.status === "verified" && this.sender !== null;
  }
  get senderStatus(): RelaySenderStatus {
    return this.status;
  }
  get verifiedSender(): VerifiedRelaySender | null {
    return this.sender;
  }
  get sendUnavailableReason(): string | null {
    if (this.canSend) return null;
    if (this.status === "read-only") return READ_ONLY_SEND;
    return this.status === "workspace-mismatch" ? SENDER_WORKSPACE_MISMATCH : SENDER_UNVERIFIED;
  }

  private async call(path: string, token: string, signal?: AbortSignal, text?: string) {
    const response = await request(
      this.fetcher,
      `${this.endpoint}/v1/${path}`,
      {
        method: text === undefined ? "GET" : "POST",
        headers: {
          Authorization: `Bearer ${token}`,
          Accept: "application/json",
          ...(text === undefined ? {} : { "Content-Type": "application/json" }),
        },
        ...(text === undefined ? {} : { body: JSON.stringify({ text }) }),
      },
      signal,
    );
    const body = record(response.body);
    if (body.ok !== true) throw new Error(INVALID_RESPONSE);
    return body.data;
  }

  private async readSenderIdentity(signal: AbortSignal): Promise<VerifiedRelaySender> {
    if (!this.sendToken) throw new Error(this.sendUnavailableReason ?? SENDER_UNVERIFIED);
    const [workspaceValue, agentValue] = await Promise.all([
      this.call("workspace", this.readToken, signal),
      this.call("agent", this.sendToken, signal),
    ]);
    if (signal.aborted) throw new Error("Agent Relay request cancelled.");
    const workspace = record(workspaceValue);
    const agent = record(agentValue);
    const workspaceId = string(workspace.id, 128);
    const senderWorkspaceId = string(agent.workspace_id, 128);
    const id = string(agent.id, 128);
    const name = string(agent.name, 512);
    if (
      workspaceId !== senderWorkspaceId ||
      (this.pinnedWorkspaceId !== null && this.pinnedWorkspaceId !== workspaceId)
    ) {
      throw new SenderWorkspaceMismatch({ message: SENDER_WORKSPACE_MISMATCH });
    }
    // Credentials are immutable on this client. Once verified, a later check
    // cannot silently rebind its displayed channel and sender to another workspace.
    this.pinnedWorkspaceId = workspaceId;
    return Object.freeze({ id, name, workspaceId });
  }

  private async verifySender(signal?: AbortSignal, fresh = false): Promise<VerifiedRelaySender> {
    if (!this.sendToken) throw new Error(this.sendUnavailableReason ?? SENDER_UNVERIFIED);
    if (signal?.aborted) throw new Error("Agent Relay request cancelled.");
    if (!fresh && this.canSend && this.sender) return this.sender;
    let attempt = this.verification;
    if (!attempt || attempt.controller.signal.aborted) {
      this.sender = null;
      this.status = "verifying";
      const controller = new AbortController();
      const current: SenderVerification = {
        controller,
        waiters: 0,
        settled: false,
        promise: this.readSenderIdentity(controller.signal).then(
          (sender) => {
            current.settled = true;
            if (this.verification === current) {
              this.sender = sender;
              this.status = "verified";
              this.verification = null;
            }
            return sender;
          },
          (error) => {
            current.settled = true;
            const mismatch = isSenderWorkspaceMismatch(error);
            if (this.verification === current) {
              this.sender = null;
              this.status = controller.signal.aborted
                ? "unverified"
                : mismatch
                  ? "workspace-mismatch"
                  : "unavailable";
              this.verification = null;
            }
            controller.abort();
            // Neither service response text nor token-bearing fetch exceptions escape.
            throw new Error(mismatch ? SENDER_WORKSPACE_MISMATCH : SENDER_UNVERIFIED);
          },
        ),
      };
      this.verification = current;
      attempt = current;
    }
    const shared = attempt;
    shared.waiters++;
    return new Promise<VerifiedRelaySender>((resolve, reject) => {
      let done = false;
      const finish = () => {
        done = true;
        signal?.removeEventListener("abort", cancel);
        shared.waiters--;
        if (shared.waiters === 0 && !shared.settled) shared.controller.abort();
      };
      const cancel = () => {
        if (done) return;
        finish();
        reject(new Error("Agent Relay request cancelled."));
      };
      signal?.addEventListener("abort", cancel, { once: true });
      if (signal?.aborted) cancel();
      shared.promise.then(
        (sender) => {
          if (done) return;
          finish();
          resolve(sender);
        },
        (error) => {
          if (done) return;
          finish();
          reject(error);
        },
      );
    });
  }

  async channels(signal?: AbortSignal): Promise<RelayChannel[]> {
    const [channels] = await Promise.all([
      this.call("channels", this.readToken, signal),
      this.sendToken ? this.verifySender(signal).catch(() => null) : Promise.resolve(null),
    ]);
    if (signal?.aborted) throw new Error("Agent Relay request cancelled.");
    return array(channels, 1_000).map((value) => ({
      name: string(record(value).name, 512),
    }));
  }

  async messages(channel: string, signal?: AbortSignal): Promise<RelayMessage[]> {
    const name = encodeURIComponent(inputText(channel, 512, "channel name"));
    return array(await this.call(`channels/${name}/messages?limit=50`, this.readToken, signal), 100)
      .map((value) => {
        const row = record(value);
        return {
          id: string(row.id, 128),
          agentName: string(row.agent_name, 512),
          text: string(row.text, 65_536, true),
          createdAt: timestamp(row.created_at),
        };
      })
      .sort((left, right) => Date.parse(left.createdAt) - Date.parse(right.createdAt));
  }

  async send(channel: string, text: string, signal?: AbortSignal): Promise<void> {
    const token = this.sendToken;
    if (!token) throw new Error(this.sendUnavailableReason ?? SENDER_UNVERIFIED);
    const name = encodeURIComponent(inputText(channel, 512, "channel name"));
    if (
      typeof text !== "string" ||
      !text.trim() ||
      text.length > 16_000 ||
      text.includes("\u0000")
    ) {
      throw new Error("Enter a message of 1–16,000 characters.");
    }
    // A direct caller cannot bypass the UI's disabled composer. Recheck even
    // after channel discovery verified the sender, before transmitting any text.
    await this.verifySender(signal, true);
    if (signal?.aborted) throw new Error("Agent Relay request cancelled.");
    await this.call(`channels/${name}/messages`, token, signal, text);
  }
}
import * as Schema from "effect/Schema";
