import { describe, expect, it } from "vite-plus/test";

import { canSetParent, groupThreads, type RelayThread, type ThreadNode } from "./threads";

function thread(id: string, overrides: Partial<RelayThread> = {}): RelayThread {
  const environmentId = overrides.environmentId ?? "local";
  return {
    key: JSON.stringify([environmentId, id]),
    environmentId,
    id,
    projectKey: "project",
    projectName: "Project",
    title: id,
    ...overrides,
  };
}

function descendants(nodes: ThreadNode[]): string[] {
  return nodes.flatMap((node) => [node.thread.key, ...descendants(node.children)]);
}

describe("groupThreads", () => {
  it("keeps identical project and thread ids in different environments separate", () => {
    const local = thread("same");
    const remote = thread("same", { environmentId: "remote" });
    const groups = groupThreads([remote, local], {});

    expect(groups.map((group) => group.key)).toEqual([
      JSON.stringify(["local", "project"]),
      JSON.stringify(["remote", "project"]),
    ]);
    expect(groups.flatMap((group) => descendants(group.roots))).toEqual([
      local.key,
      remote.key,
    ]);
  });

  it("does not infer parent links from matching names or projects", () => {
    const first = thread("a", { title: "Same task" });
    const second = thread("b", { title: "Same task" });
    const [group] = groupThreads([second, first], {});

    expect(group?.roots.map((node) => node.thread.key)).toEqual([first.key, second.key]);
    expect(group?.roots.every((node) => node.children.length === 0)).toBe(true);
  });

  it("nests explicit parent links recursively and sorts siblings by title then key", () => {
    const root = thread("root", { title: "Root" });
    const first = thread("a", { title: "Same title" });
    const second = thread("b", { title: "Same title" });
    const grandchild = thread("grandchild");
    const [group] = groupThreads([second, grandchild, root, first], {
      [first.key]: root.key,
      [second.key]: root.key,
      [grandchild.key]: second.key,
    });

    expect(group?.roots.map((node) => node.thread.key)).toEqual([root.key]);
    expect(group?.roots[0]?.children.map((node) => node.thread.key)).toEqual([
      first.key,
      second.key,
    ]);
    expect(group?.roots[0]?.children[1]?.children[0]?.thread.key).toBe(grandchild.key);
  });

  it("leaves dangling, cross-project, cross-environment and self links at the root", () => {
    const missing = thread("missing");
    const self = thread("self");
    const otherProject = thread("other-project", { projectKey: "other" });
    const otherEnvironment = thread("other-environment", { environmentId: "remote" });
    const crossProject = thread("cross-project");
    const crossEnvironment = thread("cross-environment");
    const threads = [missing, self, otherProject, otherEnvironment, crossProject, crossEnvironment];
    const groups = groupThreads(threads, {
      [missing.key]: "deleted-thread",
      [self.key]: self.key,
      [crossProject.key]: otherProject.key,
      [crossEnvironment.key]: otherEnvironment.key,
    });

    expect(groups.flatMap((group) => descendants(group.roots)).sort()).toEqual(
      threads.map((item) => item.key).sort(),
    );
    expect(groups.flatMap((group) => group.roots).every((node) => !node.children.length)).toBe(
      true,
    );
  });

  it("roots every member of a corrupt cycle and preserves valid descendants", () => {
    const first = thread("a");
    const second = thread("b");
    const third = thread("c");
    const child = thread("child");
    const [group] = groupThreads([child, third, second, first], {
      [first.key]: second.key,
      [second.key]: third.key,
      [third.key]: first.key,
      [child.key]: second.key,
    });

    expect(group?.roots.map((node) => node.thread.key)).toEqual([
      first.key,
      second.key,
      third.key,
    ]);
    expect(group?.roots[1]?.children.map((node) => node.thread.key)).toEqual([child.key]);
    expect(descendants(group?.roots ?? []).sort()).toEqual(
      [first, second, third, child].map((item) => item.key).sort(),
    );
  });

  it("preserves ambiguous duplicate keys as roots without assigning their links", () => {
    const first = thread("a");
    const duplicate = thread("b", { key: first.key });
    const parent = thread("parent");
    const [group] = groupThreads([first, duplicate, parent], { [first.key]: parent.key });

    expect(group?.roots).toHaveLength(3);
    expect(group?.roots.every((node) => node.children.length === 0)).toBe(true);
  });

  it("ignores inherited parent links", () => {
    const child = thread("child");
    const parent = thread("parent");
    const links = Object.create({ [child.key]: parent.key }) as Record<string, string>;

    expect(groupThreads([child, parent], links)[0]?.roots).toHaveLength(2);
  });

  it("does not mutate the caller's thread list or stored links", () => {
    const first = thread("z");
    const second = thread("a");
    const threads = Object.freeze([first, second]);
    const links = Object.freeze({ [second.key]: first.key });

    groupThreads(threads, links);

    expect(threads).toEqual([first, second]);
    expect(links).toEqual({ [second.key]: first.key });
  });

  it("returns no groups for an empty thread list", () => {
    expect(groupThreads([], { unknown: "parent" })).toEqual([]);
  });
});

describe("canSetParent", () => {
  it("allows a parent in the same environment and project and allows removing it", () => {
    const child = thread("child");
    const parent = thread("parent");

    expect(canSetParent([child, parent], {}, child.key, parent.key)).toBe(true);
    expect(canSetParent([child, parent], { [child.key]: parent.key }, child.key, null)).toBe(
      true,
    );
  });

  it("rejects missing identities, self links and parents in another environment or project", () => {
    const child = thread("same");
    const remote = thread("same", { environmentId: "remote" });
    const otherProject = thread("other", { projectKey: "other" });
    const threads = [child, remote, otherProject];

    expect(canSetParent(threads, {}, "missing", null)).toBe(false);
    expect(canSetParent(threads, {}, child.key, "missing")).toBe(false);
    expect(canSetParent(threads, {}, child.key, child.key)).toBe(false);
    expect(canSetParent(threads, {}, child.key, remote.key)).toBe(false);
    expect(canSetParent(threads, {}, child.key, otherProject.key)).toBe(false);
  });

  it("rejects a cycle through descendants and permits replacing an existing edge", () => {
    const root = thread("root");
    const child = thread("child");
    const grandchild = thread("grandchild");
    const sibling = thread("sibling");
    const threads = [root, child, grandchild, sibling];
    const links = { [child.key]: root.key, [grandchild.key]: child.key };

    expect(canSetParent(threads, links, root.key, grandchild.key)).toBe(false);
    expect(canSetParent(threads, links, child.key, grandchild.key)).toBe(false);
    expect(canSetParent(threads, links, child.key, sibling.key)).toBe(true);
  });

  it("rejects an already corrupt candidate ancestry but permits repairing a cycle", () => {
    const first = thread("a");
    const second = thread("b");
    const child = thread("child");
    const threads = [first, second, child];
    const links = { [first.key]: second.key, [second.key]: first.key };

    expect(canSetParent(threads, links, child.key, first.key)).toBe(false);
    expect(canSetParent(threads, links, first.key, child.key)).toBe(true);
    expect(canSetParent(threads, links, first.key, null)).toBe(true);
  });

  it("does not assign ancestry to an ambiguous duplicate key", () => {
    const first = thread("a");
    const duplicate = thread("b", { key: first.key });
    const parent = thread("parent");

    expect(canSetParent([first, duplicate, parent], {}, first.key, parent.key)).toBe(false);
    expect(canSetParent([first, duplicate, parent], {}, parent.key, first.key)).toBe(false);
  });
});
