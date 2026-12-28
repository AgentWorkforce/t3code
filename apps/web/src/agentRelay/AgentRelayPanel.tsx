import { useEffect, useRef, useState, type FormEvent } from "react";
import { T, useGT, Var } from "gt-react";
import {
  CloudSessionsClient,
  RelaycastClient,
  type SharedSession,
  type SharedEvent,
  type RelayMessage,
  type RelayChannel,
} from "@t3tools/client-runtime/agent-relay/client";
import {
  canSetParent,
  groupThreads,
  type ParentLinks,
  type RelayThread,
  type ThreadNode,
} from "@t3tools/client-runtime/agent-relay/threads";
import { Button } from "../components/ui/button";
import { ComposerBanner } from "../components/chat/ComposerBanner";
import { Input } from "../components/ui/input";
import {
  Select,
  SelectItem,
  SelectPopup,
  SelectTrigger,
  SelectValue,
} from "../components/ui/select";
import { Textarea } from "../components/ui/textarea";
import { isParentLinks, RELAY_PARENTS_KEY, usePreference } from "./preferences";
import { createSampleRelayConnection } from "./demo";
import { isElectron } from "../env";
import { createRelayFrameTransport } from "./relayTransport";

type Tab = "Lineage" | "Threads" | "Team" | "Shared" | "Connection";
const tabs: Tab[] = ["Lineage", "Threads", "Team", "Shared", "Connection"];
type SessionViewClient = Pick<CloudSessionsClient, "search" | "transcript">;
type TeamViewClient = Pick<
  RelaycastClient,
  "channels" | "messages" | "canSend" | "senderStatus" | "verifiedSender"
> &
  Partial<Pick<RelaycastClient, "send">>;
type Connection = { cloud: SessionViewClient | null; chat: TeamViewClient | null };

function configureConnection(
  gt: ReturnType<typeof useGT>,
  cloudUrl: string,
  cloudToken: string,
  chatUrl: string,
  readToken: string,
  sendToken: string,
  fetcher: typeof globalThis.fetch,
): Connection {
  if (!cloudUrl.trim() && !chatUrl.trim()) throw new Error(gt`Configure at least one connection.`);
  if (cloudUrl.trim() && !cloudToken.trim()) throw new Error(gt`Enter a Cloud access token.`);
  if (chatUrl.trim() && !readToken.trim()) throw new Error(gt`Enter a Relaycast read token.`);
  return {
    cloud: cloudUrl.trim()
      ? new CloudSessionsClient(cloudUrl.trim(), cloudToken.trim(), fetcher)
      : null,
    chat: chatUrl.trim()
      ? new RelaycastClient(chatUrl.trim(), readToken.trim(), sendToken.trim(), fetcher)
      : null,
  };
}

export type AgentRelayPanelProps = {
  threads: readonly RelayThread[];
  onOpenThread: (thread: RelayThread) => void;
  onDisable: () => void;
  collapsed?: boolean;
  onCollapse?: () => void;
};

export default function AgentRelayPanel({
  threads,
  onOpenThread,
  onDisable,
  collapsed = false,
  onCollapse,
}: AgentRelayPanelProps) {
  const gt = useGT();
  const tabLabels: Record<Tab, string> = {
    Lineage: gt`Lineage`,
    Threads: gt`Threads`,
    Team: gt`Team`,
    Shared: gt`Shared`,
    Connection: gt`Connection`,
  };
  const [tab, setTab] = useState<Tab>("Connection");
  const [connection, setConnection] = useState<Connection>({ cloud: null, chat: null });
  const [demo, setDemo] = useState(false);
  const [selected, setSelected] = useState<SharedSession | null>(null);
  const headingRef = useRef<HTMLHeadingElement>(null);
  const transportRef = useRef<ReturnType<typeof createRelayFrameTransport> | null>(null);
  const relayFetch: typeof globalThis.fetch = (...args) => {
    if (!isElectron) return globalThis.fetch(...args);
    const transport = transportRef.current ?? (transportRef.current = createRelayFrameTransport());
    return transport.fetch(...args);
  };
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- The enabled panel owns its private network frame; release pending requests and the frame when it unmounts, including Strict Mode's cleanup/setup cycle.
  useEffect(
    () => () => {
      transportRef.current?.dispose();
      transportRef.current = null;
    },
    [],
  );
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Opening the optional panel transfers browser focus to its mounted heading for keyboard users.
  useEffect(() => {
    if (!collapsed) headingRef.current?.focus();
  }, [collapsed]);
  function startDemo() {
    setConnection(createSampleRelayConnection());
    setSelected(null);
    setDemo(true);
    setTab("Shared");
  }
  function exitDemo() {
    setConnection({ cloud: null, chat: null });
    setSelected(null);
    setDemo(false);
    setTab("Connection");
  }
  if (collapsed) return null;
  return (
    <aside
      className="fixed top-12 right-2 bottom-2 z-40 flex w-105 max-w-[calc(100vw-1rem)] flex-col overflow-hidden rounded-xl border border-border bg-background text-sm text-foreground shadow-xl"
      aria-label={gt`Agent Relay workspace`}
    >
      <header className="flex shrink-0 items-center justify-between gap-2 border-b border-border p-3.5">
        <div className="min-w-0">
          <h2
            className="text-base font-semibold outline-none focus-visible:rounded-sm focus-visible:outline-2 focus-visible:outline-ring"
            ref={headingRef}
            tabIndex={-1}
          >
            <T>Agent Relay</T>
          </h2>
          <p className="mt-1 text-xs text-muted-foreground">
            <T>Keep the team in view</T>
          </p>
        </div>
        <div className="flex items-center gap-1">
          {onCollapse && (
            <Button
              variant="ghost"
              size="sm-touch"
              onClick={onCollapse}
              aria-label={gt`Hide Agent Relay`}
            >
              <T>Hide</T>
            </Button>
          )}
          <Button
            variant="outline"
            size="sm-touch"
            onClick={onDisable}
            aria-label={gt`Turn off Agent Relay`}
          >
            <T>Turn off</T>
          </Button>
        </div>
      </header>
      <nav
        className="flex shrink-0 gap-1 overflow-x-auto border-b border-border p-2"
        aria-label={gt`Agent Relay panels`}
      >
        {tabs.map((name) => (
          <button
            className="min-h-9 shrink-0 cursor-pointer rounded-md px-2.5 py-2 text-xs text-muted-foreground outline-none hover:bg-accent hover:text-accent-foreground aria-[current=page]:bg-accent aria-[current=page]:text-accent-foreground focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring pointer-coarse:min-h-11"
            type="button"
            key={name}
            aria-current={tab === name ? "page" : undefined}
            onClick={() => setTab(name)}
          >
            {tabLabels[name]}
          </button>
        ))}
      </nav>
      {demo && (
        <div className="shrink-0 px-2 pt-2">
          <ComposerBanner.Root
            detached
            density="spacious"
            variant="info"
            role="status"
            aria-label={gt`Demo Relay data`}
          >
            <ComposerBanner.Row layout="wrap-actions">
              <ComposerBanner.Content>
                <span className="flex flex-col gap-1">
                  <strong>
                    <T>Demo Relay data</T>
                  </strong>
                  <span>
                    <T>
                      Relay sessions and messages are fictional samples. T3 project threads use your
                      real connected data.
                    </T>
                  </span>
                </span>
              </ComposerBanner.Content>
              <ComposerBanner.Actions>
                <Button variant="outline" size="sm" onClick={exitDemo}>
                  <T>Exit demo</T>
                </Button>
              </ComposerBanner.Actions>
            </ComposerBanner.Row>
          </ComposerBanner.Root>
        </div>
      )}
      <div className="min-h-0 flex-1 overflow-auto p-3.5">
        {tab === "Connection" && (
          <ConnectionForm
            fetcher={relayFetch}
            connected={!demo && (connection.cloud !== null || connection.chat !== null)}
            demo={demo}
            onUseSample={startDemo}
            onConnect={(next) => {
              setConnection(next);
              setSelected(null);
              setDemo(false);
            }}
            onDisconnect={() => {
              setConnection({ cloud: null, chat: null });
              setSelected(null);
              setDemo(false);
            }}
          />
        )}
        {tab === "Threads" && <ThreadGroups threads={threads} onOpen={onOpenThread} />}
        {tab === "Team" && <TeamChat client={connection.chat} demo={demo} />}
        {tab === "Shared" && (
          <SharedThreads client={connection.cloud} selected={selected} onSelect={setSelected} />
        )}
        {tab === "Lineage" && (
          <Lineage
            threads={threads}
            selected={selected}
            onChoose={() => setTab("Shared")}
            onOpen={onOpenThread}
          />
        )}
      </div>
    </aside>
  );
}

function ConnectionForm({
  fetcher,
  connected,
  demo,
  onUseSample,
  onConnect,
  onDisconnect,
}: {
  fetcher: typeof globalThis.fetch;
  connected: boolean;
  demo: boolean;
  onUseSample: () => void;
  onConnect: (value: Connection) => void;
  onDisconnect: () => void;
}) {
  const gt = useGT();
  const [cloudUrl, setCloudUrl] = useState("");
  const [cloudToken, setCloudToken] = useState("");
  const [chatUrl, setChatUrl] = useState("");
  const [readToken, setReadToken] = useState("");
  const [sendToken, setSendToken] = useState("");
  const [error, setError] = useState("");
  function connect(event: FormEvent) {
    event.preventDefault();
    try {
      onConnect(
        configureConnection(gt, cloudUrl, cloudToken, chatUrl, readToken, sendToken, fetcher),
      );
      setCloudToken("");
      setReadToken("");
      setSendToken("");
      setError("");
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : gt`Unable to configure the connection.`);
    }
  }
  return (
    <section className="flex flex-col gap-3">
      <h3 className="text-base font-semibold">
        <T>Connection</T>
      </h3>
      <p className="leading-relaxed wrap-anywhere">
        <T>
          Connect your own Relay services. Tokens stay in this window’s memory and are cleared when
          you disconnect, turn off Relay or reload.
        </T>
      </p>
      <p className="rounded-lg border border-border border-l-4 border-l-primary p-3 leading-relaxed wrap-anywhere">
        <T>
          Cloud blocks cross-origin browser requests. Shared sessions require a trusted gateway that
          forwards the Cloud MCP endpoint and allows this frontend’s origin. Direct production Cloud
          access is unavailable.
        </T>
      </p>
      {!demo && (
        <div className="flex flex-col items-start gap-2">
          <p className="leading-relaxed">
            <T>
              Explore fictional sample sessions and read-only team chat without configuring a
              service.
            </T>
          </p>
          <Button variant="outline" onClick={onUseSample}>
            <T>Use sample Relay data</T>
          </Button>
        </div>
      )}
      {connected && (
        <div
          className="flex flex-col items-start gap-2 rounded-lg border border-border border-l-4 border-l-primary p-3 leading-relaxed"
          role="status"
        >
          <T>Connection configured. Open a panel to verify access. </T>
          <Button variant="outline" size="sm" onClick={onDisconnect}>
            <T>Disconnect</T>
          </Button>
        </div>
      )}
      <form onSubmit={connect} className="flex flex-col gap-3" autoComplete="off">
        <label className="flex min-w-0 flex-col gap-1">
          <T>Cloud MCP gateway URL</T>
          <Input
            type="url"
            dir="ltr"
            placeholder="http://127.0.0.1:8787/mcp"
            value={cloudUrl}
            onChange={(event) => setCloudUrl(event.target.value)}
          />
        </label>
        <label className="flex min-w-0 flex-col gap-1">
          <T>Cloud access token</T>
          <Input
            type="password"
            autoComplete="off"
            value={cloudToken}
            onChange={(event) => setCloudToken(event.target.value)}
          />
        </label>
        <label className="flex min-w-0 flex-col gap-1">
          <T>Relaycast base URL</T>
          <Input
            type="url"
            dir="ltr"
            placeholder="https://your-relaycast.example"
            value={chatUrl}
            onChange={(event) => setChatUrl(event.target.value)}
          />
        </label>
        <label className="flex min-w-0 flex-col gap-1">
          <T>Relaycast read token</T>
          <Input
            type="password"
            autoComplete="off"
            value={readToken}
            onChange={(event) => setReadToken(event.target.value)}
          />
        </label>
        <label className="flex min-w-0 flex-col gap-1">
          <T>Relaycast send token (optional)</T>
          <Input
            type="password"
            autoComplete="off"
            value={sendToken}
            onChange={(event) => setSendToken(event.target.value)}
          />
        </label>
        <p className="leading-relaxed wrap-anywhere">
          <T>
            Use a scoped observer for channel/message reads. Sending requires an agent token and
            sends as that agent. HTTPS or HTTP loopback only.
          </T>
        </p>
        {error && (
          <p className="leading-relaxed wrap-anywhere" role="alert">
            {error}
          </p>
        )}
        <div>
          <Button type="submit">{connected ? gt`Replace connection` : gt`Connect`}</Button>
        </div>
      </form>
    </section>
  );
}

function ThreadTree({
  nodes,
  onOpen,
  onEdit,
}: {
  nodes: readonly ThreadNode[];
  onOpen: (thread: RelayThread) => void;
  onEdit: (key: string) => void;
}) {
  const gt = useGT();
  return (
    <ul className="mt-2 space-y-2.5 border-l border-border pl-4">
      {nodes.map((item) => (
        <li key={item.thread.key}>
          <button
            className="flex min-h-9 w-full cursor-pointer flex-col gap-1 rounded-md p-2 text-left leading-relaxed whitespace-normal wrap-anywhere outline-none hover:bg-accent hover:text-accent-foreground focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring pointer-coarse:min-h-11"
            type="button"
            onClick={() => onOpen(item.thread)}
          >
            {item.thread.title}
          </button>
          <div className="mt-1 flex justify-end">
            <Button
              variant="ghost-muted"
              size="xs-multiline"
              aria-label={gt`Edit parent of ${{ title: item.thread.title }}`}
              onClick={() => onEdit(item.thread.key)}
            >
              <T>Edit parent</T>
            </Button>
          </div>
          {item.children.length > 0 && (
            <ThreadTree nodes={item.children} onOpen={onOpen} onEdit={onEdit} />
          )}
        </li>
      ))}
    </ul>
  );
}

function ThreadGroups({
  threads,
  onOpen,
}: {
  threads: readonly RelayThread[];
  onOpen: (thread: RelayThread) => void;
}) {
  const gt = useGT();
  const [parents, setParents, storageError] = usePreference<ParentLinks>(
    RELAY_PARENTS_KEY,
    {},
    isParentLinks,
  );
  const [error, setError] = useState("");
  const [editingKey, setEditingKey] = useState<string | null>(null);
  const effectiveParents = {
    ...Object.fromEntries(
      threads
        .filter((thread) => thread.nativeParentKey)
        .map((thread) => [thread.key, thread.nativeParentKey!]),
    ),
    ...parents,
  };
  const groups = groupThreads(threads, effectiveParents);
  const editing = threads.find((thread) => thread.key === editingKey);
  // Candidate validation is only needed for the one editor the user opens.
  const candidates = editing
    ? threads.filter(
        (candidate) =>
          candidate.environmentId === editing.environmentId &&
          candidate.projectKey === editing.projectKey &&
          candidate.key !== editing.key &&
          canSetParent(threads, effectiveParents, editing.key, candidate.key),
      )
    : [];
  const parentValue =
    editing && Object.hasOwn(parents, editing.key)
      ? (parents[editing.key] ?? "__native__")
      : "__native__";
  const parentLabel =
    parentValue === "__native__"
      ? gt`Use T3 relationship`
      : parentValue === ""
        ? gt`No parent`
        : (threads.find((thread) => thread.key === parentValue)?.title ?? gt`No parent`);
  function changeParent(child: RelayThread, parent: string) {
    if (
      parent !== "__native__" &&
      !canSetParent(threads, effectiveParents, child.key, parent || null)
    ) {
      setError(gt`That parent would create an invalid relationship.`);
      return;
    }
    const next = { ...parents };
    if (parent === "__native__") delete next[child.key];
    else next[child.key] = parent;
    setParents(next);
    setError("");
    setEditingKey(null);
  }
  return (
    <section className="flex flex-col gap-3">
      <h3 className="text-base font-semibold">
        <T>Project threads</T>
      </h3>
      <p className="leading-relaxed wrap-anywhere">
        <T>
          Projects stay scoped to their T3 environment. T3 parent relationships appear
          automatically. Your overrides are local to this frontend; they do not change T3 or
          establish Relay session lineage.
        </T>
      </p>
      <p className="leading-relaxed text-muted-foreground wrap-anywhere">
        <T>
          Only currently loaded, visible T3 threads appear here. Idle subagents and older settled
          work may be missing.
        </T>
      </p>
      {storageError && (
        <p className="leading-relaxed" role="alert">
          <T>Parent links could not be saved on this device.</T>
        </p>
      )}
      {error && (
        <p className="leading-relaxed" role="alert">
          {error}
        </p>
      )}
      {editing && (
        <div className="flex flex-col gap-2 rounded-lg border border-border p-3">
          <div className="min-w-0 space-y-1">
            <p className="text-xs text-muted-foreground wrap-anywhere">
              <T>
                Parent of <Var>{editing.title}</Var>
              </T>
            </p>
            <Select
              value={parentValue}
              onValueChange={(value) => {
                if (value !== null) changeParent(editing, value);
              }}
            >
              <SelectTrigger aria-label={gt`Parent of ${{ title: editing.title }}`} size="sm">
                <SelectValue>{parentLabel}</SelectValue>
              </SelectTrigger>
              <SelectPopup alignItemWithTrigger={false}>
                <SelectItem value="__native__">
                  <T>Use T3 relationship</T>
                </SelectItem>
                <SelectItem value="">
                  <T>No parent</T>
                </SelectItem>
                {candidates.map((candidate) => (
                  <SelectItem key={candidate.key} value={candidate.key}>
                    {candidate.title}
                  </SelectItem>
                ))}
              </SelectPopup>
            </Select>
          </div>
          <div>
            <Button variant="ghost-muted" size="xs" onClick={() => setEditingKey(null)}>
              <T>Cancel</T>
            </Button>
          </div>
        </div>
      )}
      {groups.length === 0 && (
        <p className="leading-relaxed">
          <T>No active T3 threads in connected environments.</T>
        </p>
      )}
      {groups.map((group) => (
        <details open key={group.key} className="rounded-lg border border-border p-3">
          <summary className="cursor-pointer font-medium outline-none focus-visible:outline-2 focus-visible:outline-ring">
            {group.name}
          </summary>
          <ThreadTree nodes={group.roots} onOpen={onOpen} onEdit={setEditingKey} />
        </details>
      ))}
    </section>
  );
}

function SharedThreads({
  client,
  selected,
  onSelect,
}: {
  client: SessionViewClient | null;
  selected: SharedSession | null;
  onSelect: (session: SharedSession | null) => void;
}) {
  const gt = useGT();
  const [query, setQuery] = useState("");
  const [sessions, setSessions] = useState<SharedSession[]>([]);
  const [cursor, setCursor] = useState<string | null>(null);
  const [activeQuery, setActiveQuery] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const controller = useRef<AbortController | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Abort the user-started Cloud search request when its panel unmounts. A newly configured connection remounts this tab.
  useEffect(() => () => controller.current?.abort(), []);
  async function search(append: boolean) {
    if (!client || loading) return;
    const text = append ? activeQuery : query.trim();
    if (!text) {
      setError(gt`Enter text to search shared sessions.`);
      return;
    }
    controller.current?.abort();
    const request = new AbortController();
    controller.current = request;
    setLoading(true);
    setError("");
    if (!append) {
      setSessions([]);
      setCursor(null);
      onSelect(null);
    }
    const page = await client
      .search(text, append ? (cursor ?? undefined) : undefined, request.signal)
      .catch(() => null);
    if (request.signal.aborted) return;
    if (page) {
      setSessions((previous) => {
        const unique = new Map(
          (append ? previous : []).map((session) => [
            JSON.stringify([session.source, session.sessionId]),
            session,
          ]),
        );
        for (const session of page.items)
          unique.set(JSON.stringify([session.source, session.sessionId]), session);
        return [...unique.values()];
      });
      setCursor(page.nextCursor);
      setActiveQuery(text);
    } else
      setError(
        gt`Shared sessions unavailable. Check the gateway, token and access scope in Connection.`,
      );
    setLoading(false);
  }
  if (!client)
    return (
      <section className="flex flex-col gap-3">
        <h3 className="text-base font-semibold">
          <T>Shared threads</T>
        </h3>
        <p className="leading-relaxed wrap-anywhere">
          <T>Configure a Cloud MCP gateway in Connection to search shared Agent Relay sessions.</T>
        </p>
      </section>
    );
  return (
    <section className="flex flex-col gap-3">
      <h3 className="text-base font-semibold">
        <T>Shared threads</T>
      </h3>
      <p className="leading-relaxed wrap-anywhere">
        <T>
          Search recorded sessions and read them inside T3. Uploaded history may be incomplete and
          does not prove an agent is running.
        </T>
      </p>
      <form
        className="flex items-end gap-2"
        onSubmit={(event) => {
          event.preventDefault();
          void search(false);
        }}
      >
        <label className="flex min-w-0 flex-1 flex-col gap-1">
          <T>Search shared sessions</T>
          <Input maxLength={500} value={query} onChange={(event) => setQuery(event.target.value)} />
        </label>
        <Button type="submit" disabled={loading}>
          <T>Search</T>
        </Button>
      </form>
      {loading && (
        <p role="status">
          <T>Searching…</T>
        </p>
      )}
      {error && (
        <p className="leading-relaxed wrap-anywhere" role="alert">
          {error}
        </p>
      )}
      {!loading && activeQuery && sessions.length === 0 && !error && (
        <p>
          <T>No shared sessions found.</T>
        </p>
      )}
      <ul className="flex flex-col gap-3">
        {sessions.map((session) => (
          <li key={JSON.stringify([session.source, session.sessionId])}>
            <button
              className="flex min-h-9 w-full cursor-pointer flex-col gap-1 rounded-lg border border-border p-2 text-left leading-relaxed whitespace-normal wrap-anywhere outline-none hover:bg-accent aria-pressed:bg-accent focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring pointer-coarse:min-h-11"
              type="button"
              aria-pressed={
                selected?.source === session.source && selected?.sessionId === session.sessionId
              }
              onClick={() => onSelect(session)}
            >
              <strong>{session.title}</strong>
              <span className="line-clamp-3 text-xs text-muted-foreground">
                {session.source} · {session.project ?? gt`No project`}
              </span>
              <span className="line-clamp-3 text-xs text-muted-foreground">{session.excerpt}</span>
            </button>
          </li>
        ))}
      </ul>
      {cursor && (
        <div>
          <Button variant="outline" disabled={loading} onClick={() => void search(true)}>
            <T>More sessions</T>
          </Button>
        </div>
      )}
      {selected && (
        <Transcript
          key={JSON.stringify([selected.source, selected.sessionId])}
          client={client}
          session={selected}
        />
      )}
    </section>
  );
}

function Transcript({ client, session }: { client: SessionViewClient; session: SharedSession }) {
  const gt = useGT();
  const [events, setEvents] = useState<SharedEvent[]>([]);
  const [cursor, setCursor] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const controller = useRef<AbortController | null>(null);
  async function readPage(next?: string, signal?: AbortSignal) {
    const page = await client.transcript(session, next, signal).catch(() => null);
    if (signal?.aborted) return;
    if (page) {
      setEvents((previous) => {
        const merged = new Map((next ? previous : []).map((event) => [event.id, event]));
        for (const event of page.items) merged.set(event.id, event);
        return [...merged.values()];
      });
      setCursor(page.nextCursor);
    } else setError(gt`Transcript unavailable. Check your connection and session access.`);
    setLoading(false);
  }
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Fetch the selected remote transcript after mount and cancel its network request when the session or client is replaced.
  useEffect(() => {
    const request = new AbortController();
    controller.current = request;
    void client.transcript(session, undefined, request.signal).then(
      (page) => {
        if (request.signal.aborted) return;
        setEvents(page.items);
        setCursor(page.nextCursor);
        setLoading(false);
      },
      () => {
        if (request.signal.aborted) return;
        setError(gt`Transcript unavailable. Check your connection and session access.`);
        setLoading(false);
      },
    );
    return () => request.abort();
  }, [client, session, gt]);
  return (
    <article
      className="flex flex-col gap-3 rounded-lg border border-border p-3"
      aria-label={gt`Shared transcript`}
    >
      <h4 className="font-semibold wrap-anywhere">{session.title}</h4>
      <p className="leading-relaxed wrap-anywhere">
        <T>
          <Var>{session.source}</Var> · Recorded transcript · Page excerpts may be truncated
        </T>
      </p>
      {error && (
        <p className="leading-relaxed" role="alert">
          {error}
        </p>
      )}
      {loading && (
        <p role="status">
          <T>Loading transcript…</T>
        </p>
      )}
      {!loading && !error && events.length === 0 && (
        <p>
          <T>No recorded events available.</T>
        </p>
      )}
      <ol className="flex flex-col gap-3">
        {events.map((event) => (
          <li className="border-b border-border pb-3" key={event.id}>
            <div className="flex flex-wrap items-end gap-2">
              <strong>{event.role}</strong>
              <time className="text-2xs text-muted-foreground" dateTime={event.timestamp}>
                {new Date(event.timestamp).toLocaleString()}
              </time>
            </div>
            <pre className="pt-2 font-sans leading-relaxed whitespace-pre-wrap wrap-anywhere">
              {event.content}
            </pre>
          </li>
        ))}
      </ol>
      {cursor && (
        <div>
          <Button
            variant="outline"
            disabled={loading}
            onClick={() => {
              setLoading(true);
              setError("");
              void readPage(cursor, controller.current?.signal);
            }}
          >
            <T>More transcript</T>
          </Button>
        </div>
      )}
    </article>
  );
}

function LineageTree({
  nodes,
  onOpen,
}: {
  nodes: readonly ThreadNode[];
  onOpen: (thread: RelayThread) => void;
}) {
  return (
    <ul className="mt-2 space-y-2.5 border-l border-border pl-4">
      {nodes.map((item) => (
        <li key={item.thread.key}>
          <button
            className="flex min-h-9 w-full cursor-pointer flex-col gap-1 rounded-md p-2 text-left leading-relaxed whitespace-normal wrap-anywhere outline-none hover:bg-accent hover:text-accent-foreground focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring pointer-coarse:min-h-11"
            type="button"
            onClick={() => onOpen(item.thread)}
          >
            {item.thread.title}
          </button>
          {item.thread.nativeRelationship && (
            <p className="leading-relaxed wrap-anywhere">
              <T>
                T3 relationship: <Var>{item.thread.nativeRelationship}</Var>
              </T>
            </p>
          )}
          <ul className="mt-2 space-y-2.5 border-l border-border pl-4">
            <li>
              <T>Initial prompt: unavailable in thread summary</T>
            </li>
            <li>
              <T>Implementation: T3 thread record</T>
            </li>
            <li>
              <T>Linked PRs</T>
              {item.thread.pullRequests?.length ? (
                <ul className="mt-2 space-y-2.5 border-l border-border pl-4">
                  {item.thread.pullRequests.map((url) => (
                    <li className="wrap-anywhere" key={url}>
                      {url}
                    </li>
                  ))}
                </ul>
              ) : (
                <p className="leading-relaxed">
                  <T>No linked PR evidence</T>
                </p>
              )}
            </li>
            <li>
              <T>Linked issues (bug classification unavailable)</T>
              {item.thread.issues?.length ? (
                <ul className="mt-2 space-y-2.5 border-l border-border pl-4">
                  {item.thread.issues.map((issue) => (
                    <li className="wrap-anywhere" key={issue}>
                      {issue}
                    </li>
                  ))}
                </ul>
              ) : (
                <p className="leading-relaxed">
                  <T>No linked issue evidence</T>
                </p>
              )}
            </li>
          </ul>
          {item.children.length > 0 && <LineageTree nodes={item.children} onOpen={onOpen} />}
        </li>
      ))}
    </ul>
  );
}

function Lineage({
  threads,
  selected,
  onChoose,
  onOpen,
}: {
  threads: readonly RelayThread[];
  selected: SharedSession | null;
  onChoose: () => void;
  onOpen: (thread: RelayThread) => void;
}) {
  const gt = useGT();
  const links = Object.fromEntries(
    threads
      .filter((thread) => thread.nativeParentKey)
      .map((thread) => [thread.key, thread.nativeParentKey!]),
  );
  const groups = groupThreads(threads, links);
  return (
    <section className="flex flex-col gap-3">
      <h3 className="text-base font-semibold">
        <T>SDLC lineage</T>
      </h3>
      <p className="rounded-lg border border-border border-l-4 border-l-primary p-3 leading-relaxed wrap-anywhere">
        <T>
          Partial coverage: shared-session MCP does not expose parent relationships, PR records or
          bug links. Projects, titles and timestamps are not evidence of lineage.
        </T>
      </p>
      <h4 className="font-semibold">
        <T>T3 evidence</T>
      </h4>
      <p className="leading-relaxed text-muted-foreground wrap-anywhere">
        <T>
          Only currently loaded, visible T3 threads appear here. Idle subagents and older settled
          work may be missing.
        </T>
      </p>
      <p className="leading-relaxed wrap-anywhere">
        <T>
          Only recorded T3 parent relationships and linked PR/issue records appear below. A linked
          issue does not establish a PR-to-bug relationship. Local grouping overrides are excluded.
        </T>
      </p>
      {groups.map((group) => (
        <details className="rounded-lg border border-border p-3" key={group.key} open>
          <summary className="cursor-pointer font-medium outline-none focus-visible:outline-2 focus-visible:outline-ring">
            {group.name}
          </summary>
          <LineageTree nodes={group.roots} onOpen={onOpen} />
        </details>
      ))}
      {groups.length === 0 && (
        <p>
          <T>No T3 thread evidence available.</T>
        </p>
      )}
      <h4 className="font-semibold">
        <T>Shared Relay evidence</T>
      </h4>
      {selected ? (
        <ul className="mt-2 space-y-2.5 border-l border-border pl-4">
          <li>
            <strong className="wrap-anywhere">{selected.title}</strong>
            <p className="leading-relaxed wrap-anywhere">
              {selected.source} · {selected.sessionId}
            </p>
            <ul className="mt-2 space-y-2.5 border-l border-border pl-4">
              <li>
                <T>Recorded session evidence</T>
                <p className="leading-relaxed wrap-anywhere">
                  {selected.excerpt || gt`No excerpt in this search result.`}
                </p>
              </li>
              <li>
                <T>Initial prompt → implementation: relationship unavailable</T>
              </li>
              <li>
                <T>Implementation → PR: relationship unavailable</T>
              </li>
              <li>
                <T>PR → bug report: relationship unavailable</T>
              </li>
            </ul>
          </li>
        </ul>
      ) : (
        <p className="leading-relaxed">
          <T>Choose a shared thread to inspect its available evidence.</T>
        </p>
      )}
      <div>
        <Button variant="outline" onClick={onChoose}>
          <T>Choose shared thread</T>
        </Button>
      </div>
    </section>
  );
}

function TeamChat({ client, demo }: { client: TeamViewClient | null; demo: boolean }) {
  return (
    <section className="flex flex-col gap-3">
      <h3 className="text-base font-semibold">
        <T>Team chat</T>
      </h3>
      {client ? (
        <>
          <p className="leading-relaxed wrap-anywhere">
            {demo ? (
              <T>
                Fictional sample messages. This read-only preview is not connected to a Relay
                service.
              </T>
            ) : (
              <T>
                Live updates by polling every 5 seconds while this panel is open. Displays the
                latest 50 messages.
              </T>
            )}
          </p>
          <TeamChannels client={client} demo={demo} />
        </>
      ) : (
        <p className="leading-relaxed">
          <T>Configure a Relaycast connection to view team chat.</T>
        </p>
      )}
    </section>
  );
}

function TeamChannels({ client, demo }: { client: TeamViewClient; demo: boolean }) {
  const gt = useGT();
  const [channels, setChannels] = useState<RelayChannel[]>([]);
  const [channel, setChannel] = useState("");
  const [error, setError] = useState("");
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Discover authorized channels from the configured Relaycast service and abort that network request when this connection's panel unmounts.
  useEffect(() => {
    const request = new AbortController();
    void client
      .channels(request.signal)
      .then((items) => {
        if (!request.signal.aborted) {
          setChannels(items);
          setChannel(items[0]?.name ?? "");
        }
      })
      .catch(() => {
        if (!request.signal.aborted)
          setError(gt`Channels unavailable. Check the Relaycast connection and read scope.`);
      });
    return () => request.abort();
  }, [client, gt]);
  return (
    <>
      <div className="min-w-0 space-y-1">
        <p>
          <T>Channel</T>
        </p>
        <Select
          value={channel}
          onValueChange={(value) => {
            if (value !== null) setChannel(value);
          }}
        >
          <SelectTrigger aria-label={gt`Channel`}>
            <SelectValue>{channel ? `#${channel}` : ""}</SelectValue>
          </SelectTrigger>
          <SelectPopup alignItemWithTrigger={false}>
            {channels.map((item) => (
              <SelectItem key={item.name} value={item.name}>
                #{item.name}
              </SelectItem>
            ))}
          </SelectPopup>
        </Select>
      </div>
      {error && (
        <p className="leading-relaxed wrap-anywhere" role="alert">
          {error}
        </p>
      )}
      {!error && channels.length === 0 && (
        <p>
          <T>No channels loaded.</T>
        </p>
      )}
      {channel && <ChannelFeed key={channel} client={client} channel={channel} demo={demo} />}
    </>
  );
}

/** A selected channel owns its draft and messages; changing channels mounts a fresh feed. */
function ChannelFeed({
  client,
  channel,
  demo,
}: {
  client: TeamViewClient;
  channel: string;
  demo: boolean;
}) {
  const gt = useGT();
  const [messages, setMessages] = useState<RelayMessage[]>([]);
  const [text, setText] = useState("");
  const [error, setError] = useState("");
  const [sendError, setSendError] = useState("");
  const [sendNotice, setSendNotice] = useState("");
  const [sending, setSending] = useState(false);
  const [updated, setUpdated] = useState<string | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Own this mounted channel's Relaycast reads and five-second polling timer; cancel the request and timer when leaving the feed.
  useEffect(() => {
    const request = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    async function refresh() {
      if (request.signal.aborted) return;
      const items = await client.messages(channel, request.signal).catch(() => null);
      if (request.signal.aborted) return;
      if (items) {
        setMessages(items);
        setUpdated(new Date().toISOString());
        setError("");
      } else setError(gt`Chat updates unavailable. Retrying while this panel is open.`);
      if (!demo) timer = setTimeout(() => void refresh(), 5000);
    }
    void refresh();
    return () => {
      request.abort();
      if (timer) clearTimeout(timer);
    };
  }, [client, channel, demo, gt]);
  const sendController = useRef<AbortController | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- A user-started send and its follow-up read must stop updating this feed after the feed unmounts. The selected channel is keyed and changing the connection closes this tab.
  useEffect(() => () => sendController.current?.abort(), []);
  async function send(event: FormEvent) {
    event.preventDefault();
    if (!client.canSend || !client.send || !text.trim() || sending) return;
    const request = new AbortController();
    sendController.current = request;
    setSending(true);
    setSendError("");
    setSendNotice("");
    const sent = await client.send(channel, text.trim(), request.signal).then(
      () => true,
      () => false,
    );
    if (request.signal.aborted) return;
    if (!sent) {
      setSendError(
        client.senderStatus === "verified"
          ? gt`Message delivery could not be confirmed. Check channel membership and send permission before retrying.`
          : gt`Message was not sent because sender verification failed. Check the connection.`,
      );
      setSending(false);
      return;
    }
    setText("");
    const items = await client.messages(channel, request.signal).catch(() => null);
    if (request.signal.aborted) return;
    if (items) {
      setMessages(items);
      setUpdated(new Date().toISOString());
    } else setSendNotice(gt`Message sent. Chat refresh is unavailable.`);
    setSending(false);
  }
  const sender = client.verifiedSender;
  return (
    <>
      {error && (
        <p className="leading-relaxed wrap-anywhere" role="alert">
          {error}
        </p>
      )}
      {updated && !demo && (
        <p>
          <T>
            Last update{" "}
            <time dateTime={updated}>
              <Var>{new Date(updated).toLocaleTimeString()}</Var>
            </time>
          </T>
        </p>
      )}
      <ol className="flex flex-col gap-3" aria-label={gt`Team messages`}>
        {messages.map((message) => (
          <li className="border-b border-border pb-3" key={message.id}>
            <strong>{message.agentName}</strong>
            <time className="block text-2xs text-muted-foreground" dateTime={message.createdAt}>
              {new Date(message.createdAt).toLocaleTimeString()}
            </time>
            <p className="pt-1 leading-relaxed whitespace-pre-wrap wrap-anywhere">{message.text}</p>
          </li>
        ))}
      </ol>
      {sender && (
        <p className="leading-relaxed wrap-anywhere">
          <T>
            Verified sender: <Var>{sender.name}</Var>
          </T>
        </p>
      )}
      {client.canSend && client.send ? (
        <form className="flex flex-col gap-3" onSubmit={(event) => void send(event)}>
          <label className="flex min-w-0 flex-col gap-1">
            <T>Message</T>
            <Textarea
              rows={3}
              value={text}
              maxLength={16000}
              onChange={(event) => setText(event.target.value)}
            />
          </label>
          <div>
            <Button type="submit" disabled={sending || !text.trim()}>
              {sending ? gt`Sending…` : gt`Send as connected agent`}
            </Button>
          </div>
        </form>
      ) : demo ? (
        <p className="leading-relaxed">
          <T>Sample chat is read only. Exit demo to configure a Relay service.</T>
        </p>
      ) : client.senderStatus === "read-only" ? (
        <p className="leading-relaxed">
          <T>Read only. Add an agent send token in Connection to send messages.</T>
        </p>
      ) : (
        <p className="leading-relaxed wrap-anywhere" role="alert">
          {client.senderStatus === "workspace-mismatch"
            ? gt`Sending blocked: read and send tokens belong to different workspaces. Replace the connection.`
            : gt`Sending unavailable. Verify the agent token and workspace in Connection.`}
        </p>
      )}
      {sendError && (
        <p className="leading-relaxed wrap-anywhere" role="alert">
          {sendError}
        </p>
      )}
      {sendNotice && (
        <p className="leading-relaxed wrap-anywhere" role="status">
          {sendNotice}
        </p>
      )}
    </>
  );
}
