import { lazy, Suspense, useState } from "react";
import { T, useGT } from "gt-react";
import { useNavigate } from "@tanstack/react-router";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { RelayThread } from "@t3tools/client-runtime/agent-relay/threads";
import { RenderErrorBoundary } from "../components/RenderErrorBoundary";
import { Button } from "../components/ui/button";
import { readThreadShell, useProjects, useQuietThreadShells } from "../state/entities";
import { resolveThreadOpenRoute } from "../lib/sideChatPane";
import { buildThreadRouteParams } from "../threadRoutes";
import { isBoolean, RELAY_ENABLED_KEY, usePreference } from "./preferences";

const Panel = lazy(() => import("./AgentRelayPanel"));

/** The stock shell only loads the panel and subscribes to thread data after opt-in. */
export function AgentRelayChrome() {
  const gt = useGT();
  const [enabled, setEnabled, storageError] = usePreference(RELAY_ENABLED_KEY, false, isBoolean);
  const [collapsed, setCollapsed] = useState(false);
  function disable() {
    setEnabled(false);
    setCollapsed(false);
  }
  return (
    <>
      {(!enabled || collapsed) && (
        <div className="fixed right-3 bottom-3 z-50">
          <Button
            variant="outline"
            size="sm-touch"
            onClick={() => {
              setEnabled(true);
              setCollapsed(false);
            }}
            aria-label={enabled ? gt`Show Agent Relay` : gt`Enable Agent Relay`}
          >
            <T>Agent Relay</T>
          </Button>
        </div>
      )}
      {enabled && (
        <RenderErrorBoundary
          fallback={
            <div
              className="fixed right-3 bottom-3 z-50 flex items-center gap-2 rounded-lg border border-border bg-background p-3 text-sm"
              role="alert"
            >
              <T>Agent Relay could not open.</T>
              <Button variant="outline" size="sm" onClick={disable}>
                <T>Turn off</T>
              </Button>
            </div>
          }
        >
          <Suspense
            fallback={
              <div
                className="fixed right-3 bottom-3 z-50 flex items-center gap-2 rounded-lg border border-border bg-background p-3 text-sm"
                role="status"
              >
                <T>Loading Agent Relay…</T>
                <Button variant="outline" size="sm" onClick={disable}>
                  <T>Turn off</T>
                </Button>
              </div>
            }
          >
            <ConnectedPanel
              collapsed={collapsed}
              onCollapse={() => setCollapsed(true)}
              onDisable={disable}
            />
          </Suspense>
        </RenderErrorBoundary>
      )}
      {storageError && (
        <p
          className="fixed right-3 bottom-14 z-50 rounded-lg border border-border bg-background p-2 text-xs"
          role="alert"
        >
          <T>Agent Relay preference could not be saved.</T>
        </p>
      )}
    </>
  );
}

function ConnectedPanel({
  onDisable,
  onCollapse,
  collapsed,
}: {
  onDisable: () => void;
  onCollapse: () => void;
  collapsed: boolean;
}) {
  const gt = useGT();
  const shells = useQuietThreadShells();
  const projects = useProjects();
  const navigate = useNavigate();
  const names = new Map(
    projects.map((project) => [JSON.stringify([project.environmentId, project.id]), project.title]),
  );
  const threads: RelayThread[] = shells
    .filter((thread) => !thread.archivedAt)
    .map((thread) => ({
      key: JSON.stringify([thread.environmentId, thread.id]),
      environmentId: thread.environmentId,
      id: thread.id,
      projectKey: thread.projectId,
      projectName:
        names.get(JSON.stringify([thread.environmentId, thread.projectId])) ?? gt`Unknown project`,
      title: thread.title,
      ...(thread.lineage.parentThreadId
        ? {
            nativeParentKey: JSON.stringify([thread.environmentId, thread.lineage.parentThreadId]),
            nativeRelationship: thread.lineage.relationshipToParent ?? "parent",
          }
        : {}),
      pullRequests: [
        ...new Set([
          ...(thread.pullRequests ?? [])
            .filter((link) => link.source !== "stack-dismissed")
            .map((link) => link.url),
          ...(thread.linkedPullRequest ? [thread.linkedPullRequest.url] : []),
        ]),
      ],
      issues: (thread.issues ?? []).map((issue) => `${issue.displayKey}: ${issue.title}`),
    }));
  return (
    <Panel
      threads={threads}
      collapsed={collapsed}
      onCollapse={onCollapse}
      onDisable={onDisable}
      onOpenThread={(thread) => {
        const ref = scopeThreadRef(
          EnvironmentId.make(thread.environmentId),
          ThreadId.make(thread.id),
        );
        void navigate({
          to: "/$environmentId/$threadId",
          params: buildThreadRouteParams(resolveThreadOpenRoute(ref, readThreadShell(ref), false)),
        });
      }}
    />
  );
}
