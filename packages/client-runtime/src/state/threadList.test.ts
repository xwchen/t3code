import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import type { EnvironmentThreadShell } from "./models.ts";
import { partitionThreadList } from "./threadList.ts";

function shell(id: string, snoozedUntil: string | null): EnvironmentThreadShell {
  const thread: Partial<EnvironmentThreadShell> = {
    id: ThreadId.make(id),
    environmentId: EnvironmentId.make("env-a"),
    projectId: ProjectId.make("project-a"),
    title: id,
    updatedAt: "2026-04-10T00:00:00.000Z",
    archivedAt: null,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: ThreadId.make(id) },
    snoozedUntil,
  };
  return thread as EnvironmentThreadShell;
}

describe("partitionThreadList", () => {
  it("orders snoozed threads by wake time, missing or invalid wakes first, ties in input order", () => {
    const partition = partitionThreadList({
      threads: [
        shell("late", "2026-04-12T09:00:00.000Z"),
        shell("tie-a", "2026-04-11T09:00:00.000Z"),
        shell("invalid", "not a date"),
        shell("early", "2026-04-10T13:00:00.000Z"),
        shell("tie-b", "2026-04-11T09:00:00.000Z"),
        shell("missing", null),
      ],
      now: "2026-04-10T12:00:00.000Z",
      overrideThread: (thread) => ({ section: "snoozed", thread }),
    });

    expect(partition.snoozedThreads.map((thread) => thread.id)).toEqual([
      "invalid",
      "missing",
      "early",
      "tie-a",
      "tie-b",
      "late",
    ]);
  });
  it("lists a settled member inside its group in place until the whole group settles", () => {
    const groupA = { id: "group-a", name: "Alpha" };
    const groupB = { id: "group-b", name: "Beta" };
    const row = (
      id: string,
      activeOrderKey: string,
      extra: Partial<EnvironmentThreadShell>,
    ): EnvironmentThreadShell => ({ ...shell(id, null), activeOrderKey, ...extra });
    const partition = partitionThreadList({
      threads: [
        row("a-first", "a0", { group: groupA }),
        row("a-done", "a1", { group: groupA, settledOverride: "settled" }),
        row("a-last", "a2", { group: groupA }),
        row("loose-done", "a3", { settledOverride: "settled" }),
        row("b-done", "a4", { group: groupB, settledOverride: "settled" }),
      ],
      now: "2026-04-10T12:00:00.000Z",
    });

    expect(partition.activeThreads.map((thread) => thread.id)).toEqual([
      "a-first",
      "a-done",
      "a-last",
    ]);
    expect(partition.settledThreads.map((thread) => thread.id).toSorted()).toEqual([
      "b-done",
      "loose-done",
    ]);
  });

  it("lists a settled member with its pinned group", () => {
    const group = { id: "group-a", name: "Alpha" };
    const partition = partitionThreadList({
      threads: [
        {
          ...shell("pinned", null),
          group,
          pinnedAt: "2026-04-10T00:00:00.000Z",
          pinOrderKey: "a0",
        },
        { ...shell("done", null), group, settledOverride: "settled" },
      ],
      now: "2026-04-10T12:00:00.000Z",
    });

    expect(partition.pinnedThreads.map((thread) => thread.id)).toEqual(["pinned", "done"]);
    expect(partition.activeThreads).toEqual([]);
    expect(partition.settledThreads).toEqual([]);
  });
  it("keeps settled threads in Settled in project folders, which hide groups", () => {
    const group = { id: "group-a", name: "Alpha" };
    const partition = partitionThreadList({
      threads: [
        { ...shell("open", null), group },
        { ...shell("done", null), group, settledOverride: "settled" },
      ],
      now: "2026-04-10T12:00:00.000Z",
      sortActiveBySend: true,
    });

    expect(partition.activeThreads.map((thread) => thread.id)).toEqual(["open"]);
    expect(partition.settledThreads.map((thread) => thread.id)).toEqual(["done"]);
  });
});
