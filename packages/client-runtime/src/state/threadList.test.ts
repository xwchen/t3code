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

const review = { id: "review", name: "Review" } as NonNullable<EnvironmentThreadShell["group"]>;
const ship = { id: "ship", name: "Ship" } as NonNullable<EnvironmentThreadShell["group"]>;

function listed(
  id: string,
  options: {
    readonly group?: EnvironmentThreadShell["group"];
    readonly input?: boolean;
    readonly orderKey: string;
    readonly pinned?: boolean;
  },
): EnvironmentThreadShell {
  return {
    ...shell(id, null),
    createdAt: "2026-04-10T00:00:00.000Z",
    group: options.group ?? null,
    hasPendingUserInput: options.input === true,
    hasPendingApprovals: false,
    activeOrderKey: options.pinned ? null : options.orderKey,
    pinnedAt: options.pinned ? "2026-04-10T00:00:00.000Z" : null,
    pinOrderKey: options.pinned ? options.orderKey : null,
    settledOverride: null,
  } as EnvironmentThreadShell;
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

  it("lists a group's Input threads first and keeps every other row in its order", () => {
    const partition = partitionThreadList({
      threads: [
        listed("review-1", { group: review, orderKey: "a1" }),
        listed("review-2", { group: review, orderKey: "a2" }),
        listed("review-3", { group: review, orderKey: "a3", input: true }),
        listed("ship-1", { group: ship, orderKey: "a4", input: true }),
        listed("ship-2", { group: ship, orderKey: "a5" }),
        listed("loose-1", { orderKey: "a6" }),
        listed("loose-2", { orderKey: "a7", input: true }),
      ],
      now: "2026-04-10T12:00:00.000Z",
    });

    expect(partition.activeThreads.map((thread) => thread.id)).toEqual([
      "review-3",
      "review-1",
      "review-2",
      "ship-1",
      "ship-2",
      "loose-1",
      "loose-2",
    ]);
  });

  it("lists a pinned group's Input threads first", () => {
    const partition = partitionThreadList({
      threads: [
        listed("pinned-1", { group: review, orderKey: "a1", pinned: true }),
        listed("pinned-2", { group: review, orderKey: "a2", pinned: true }),
        listed("pinned-3", { group: review, orderKey: "a3", pinned: true, input: true }),
      ],
      now: "2026-04-10T12:00:00.000Z",
    });

    expect(partition.pinnedThreads.map((thread) => thread.id)).toEqual([
      "pinned-3",
      "pinned-1",
      "pinned-2",
    ]);
  });
});
