import type {
  CloudSessionsClient,
  Page,
  RelaycastClient,
  RelayMessage,
  SharedEvent,
  SharedSession,
} from "@t3tools/client-runtime/agent-relay/client";

// Fictional preview content stays separate from native T3 records and live service adapters.
const sessions: SharedSession[] = [
  {
    source: "demo",
    sessionId: "sample-focus-timer",
    // oxlint-disable-next-line t3code/no-untranslated-copy -- Fictional session titles model user-authored content, which stays in its source language.
    title: "Sample: focus timer",
    project: "Fictional Lantern project",
    excerpt:
      "Fictional sample: explore a focus timer with clear pause controls and a keyboard shortcut.",
  },
  {
    source: "demo",
    sessionId: "sample-empty-states",
    // oxlint-disable-next-line t3code/no-untranslated-copy -- Fictional session titles model user-authored content, which stays in its source language.
    title: "Sample: review empty states",
    project: "Fictional Lantern project",
    excerpt: "Fictional sample: review empty-state guidance before a first timer is created.",
  },
];

const events: Record<string, SharedEvent[]> = {
  "sample-focus-timer": [
    {
      id: "sample-timer-prompt",
      role: "user",
      content:
        "Fictional sample prompt: make a small focus timer with an obvious pause button and a keyboard shortcut.",
      timestamp: "2026-01-01T09:00:00.000Z",
    },
    {
      id: "sample-timer-implementation",
      role: "assistant",
      content:
        "Fictional sample implementation note: separate the timer display from the controls, then test pausing and resuming.",
      timestamp: "2026-01-01T09:02:00.000Z",
    },
    {
      id: "sample-timer-review",
      role: "assistant",
      content:
        "Fictional sample review: keep the pause action discoverable when the timer is running. No real PR or bug relationship is attached to this sample.",
      timestamp: "2026-01-01T09:05:00.000Z",
    },
  ],
  "sample-empty-states": [
    {
      id: "sample-empty-prompt",
      role: "user",
      content: "Fictional sample prompt: explain how to begin when the timer list is empty.",
      timestamp: "2026-01-01T10:00:00.000Z",
    },
    {
      id: "sample-empty-review",
      role: "assistant",
      content:
        "Fictional sample review: show one clear create action and explain what happens next.",
      timestamp: "2026-01-01T10:03:00.000Z",
    },
  ],
};

const messages: RelayMessage[] = [
  {
    id: "sample-team-design",
    agentName: "sample-designer",
    // oxlint-disable-next-line t3code/no-untranslated-copy -- This fixture models an agent-authored chat message, not application UI copy.
    text: "Fictional sample: the focus timer is ready for a design review.",
    createdAt: "2026-01-01T09:06:00.000Z",
  },
  {
    id: "sample-team-review",
    agentName: "sample-reviewer",
    // oxlint-disable-next-line t3code/no-untranslated-copy -- This fixture models an agent-authored chat message, not application UI copy.
    text: "Fictional sample: I will check the pause controls and empty-state guidance. This is a read-only preview, not a live team.",
    createdAt: "2026-01-01T09:07:00.000Z",
  },
];

export function createSampleRelayConnection() {
  const cloud: Pick<CloudSessionsClient, "search" | "transcript"> = {
    async search(query): Promise<Page<SharedSession>> {
      const text = query.toLowerCase();
      return {
        items: sessions
          .filter((session) =>
            [session.title, session.project, session.excerpt]
              .join(" ")
              .toLowerCase()
              .includes(text),
          )
          .map((session) => ({ ...session })),
        nextCursor: null,
      };
    },
    async transcript(identity, cursor): Promise<Page<SharedEvent>> {
      const rows = identity.source === "demo" ? (events[identity.sessionId] ?? []) : [];
      const offset = cursor === "sample-page-2" ? 2 : 0;
      return {
        items: rows.slice(offset, offset + 2).map((event) => ({ ...event })),
        nextCursor: rows.length > offset + 2 ? "sample-page-2" : null,
      };
    },
  };
  const chat = {
    canSend: false,
    senderStatus: "read-only",
    verifiedSender: null,
    async channels() {
      return [{ name: "sample-team" }];
    },
    async messages(channel: string) {
      return channel === "sample-team" ? messages.map((message) => ({ ...message })) : [];
    },
  } satisfies Pick<
    RelaycastClient,
    "channels" | "messages" | "canSend" | "senderStatus" | "verifiedSender"
  >;
  return { cloud, chat };
}
