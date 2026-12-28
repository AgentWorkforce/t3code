export interface RelayThread {
  /** Environment-scoped identity, such as JSON.stringify([environmentId, id]). */
  key: string;
  environmentId: string;
  id: string;
  projectKey: string;
  projectName: string;
  title: string;
  nativeParentKey?: string;
  nativeRelationship?: string;
  pullRequests?: readonly string[];
  issues?: readonly string[];
}

export type ParentLinks = Record<string, string>;

export interface ThreadNode {
  thread: RelayThread;
  children: ThreadNode[];
}

export interface ThreadGroup {
  key: string;
  name: string;
  roots: ThreadNode[];
}

function indexThreads(threads: readonly RelayThread[]) {
  const byKey = new Map<string, RelayThread | null>();
  for (const thread of threads) {
    // Ambiguous stored identities cannot safely establish a relationship.
    byKey.set(thread.key, byKey.has(thread.key) ? null : thread);
  }
  return byKey;
}

function sameProject(left: RelayThread, right: RelayThread) {
  return (
    left.environmentId === right.environmentId && left.projectKey === right.projectKey
  );
}

function storedParent(
  thread: RelayThread,
  links: ParentLinks,
  byKey: ReadonlyMap<string, RelayThread | null>,
) {
  if (byKey.get(thread.key) !== thread || !Object.hasOwn(links, thread.key)) return null;
  const parentKey = links[thread.key];
  if (typeof parentKey !== "string") return null;
  const parent = byKey.get(parentKey);
  return parent && parent !== thread && sameProject(thread, parent) ? parent : null;
}

/** Only explicit links within one environment and project may establish ancestry. */
export function canSetParent(
  threads: readonly RelayThread[],
  links: ParentLinks,
  childKey: string,
  parentKey: string | null,
): boolean {
  const byKey = indexThreads(threads);
  const child = byKey.get(childKey);
  if (!child) return false;
  if (parentKey === null) return true;
  const parent = byKey.get(parentKey);
  if (!parent || !sameProject(child, parent)) return false;

  const seen = new Set([child.key]);
  let ancestor: RelayThread | null = parent;
  while (ancestor) {
    if (seen.has(ancestor.key)) return false;
    seen.add(ancestor.key);
    ancestor = storedParent(ancestor, links, byKey);
  }
  return true;
}

/** Invalid stored edges become roots, keeping every thread reachable. */
export function groupThreads(
  threads: readonly RelayThread[],
  links: ParentLinks,
): ThreadGroup[] {
  const byKey = indexThreads(threads);
  const nodes = threads.map((thread): ThreadNode => ({ thread, children: [] }));
  const nodeByThread = new Map(nodes.map((node) => [node.thread, node]));
  const parents = new Map<ThreadNode, ThreadNode>();
  for (const node of nodes) {
    const parent = storedParent(node.thread, links, byKey);
    if (parent) parents.set(node, nodeByThread.get(parent)!);
  }

  // Cut every edge participating in a cycle. Valid descendants can still
  // appear beneath those newly rooted threads. Iteration also handles deep trees.
  const completed = new Set<ThreadNode>();
  const cyclic = new Set<ThreadNode>();
  for (const node of nodes) {
    const path: ThreadNode[] = [];
    const positions = new Map<ThreadNode, number>();
    let ancestor: ThreadNode | undefined = node;
    while (ancestor && !completed.has(ancestor)) {
      const cycleStart = positions.get(ancestor);
      if (cycleStart !== undefined) {
        for (const member of path.slice(cycleStart)) cyclic.add(member);
        break;
      }
      positions.set(ancestor, path.length);
      path.push(ancestor);
      ancestor = parents.get(ancestor);
    }
    for (const member of path) completed.add(member);
  }

  nodes.sort(
    (left, right) =>
      left.thread.title.localeCompare(right.thread.title) ||
      left.thread.key.localeCompare(right.thread.key),
  );
  const groups = new Map<string, ThreadGroup>();
  for (const node of nodes) {
    const { thread } = node;
    const key = JSON.stringify([thread.environmentId, thread.projectKey]);
    let group = groups.get(key);
    if (!group) {
      group = { key, name: thread.projectName, roots: [] };
      groups.set(key, group);
    }
    const parent = parents.get(node);
    if (parent && !cyclic.has(node)) parent.children.push(node);
    else group.roots.push(node);
  }
  return [...groups.values()].sort(
    (left, right) => left.name.localeCompare(right.name) || left.key.localeCompare(right.key),
  );
}
