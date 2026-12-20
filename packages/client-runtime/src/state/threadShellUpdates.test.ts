import type { OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { partitionThreadList } from "./threadList.ts";
import { settle } from "./threadShellUpdates.ts";

const NOW = DateTime.makeUnsafe("2026-04-10T12:00:00.000Z");

function shell(overrides: Partial<OrchestrationV2ThreadShell>): OrchestrationV2ThreadShell {
  return {
    status: "completed",
    pendingRuntimeRequest: null,
    settledOverride: null,
    settledAt: null,
    unsettledAt: null,
    activeOrderKey: "a0",
    activeOrderAt: NOW,
    pinnedAt: null,
    pinOrderKey: null,
    snoozedAt: null,
    snoozedUntil: null,
    ...overrides,
  } as OrchestrationV2ThreadShell;
}

describe("settle", () => {
  it("keeps a group member's place in its group and clears an ungrouped thread's", () => {
    const grouped = settle(shell({ group: { id: "group-a", name: "Alpha" } }), NOW, true);
    expect(grouped.activeOrderKey).toBe("a0");
    expect(grouped.settledOverride).toBe("settled");

    const ungrouped = settle(shell({ group: null }), NOW, true);
    expect(ungrouped.activeOrderKey).toBeNull();
    expect(ungrouped.activeOrderAt).toBeNull();
  });

  it("keeps a hand-placed group in order when its last member settles", () => {
    const group = { id: "group-a", name: "Alpha" };
    const member = (id: string, activeOrderKey: string, createdAt: string) =>
      shell({
        id: id as OrchestrationV2ThreadShell["id"],
        group,
        activeOrderKey,
        createdAt: `2026-04-10T0${createdAt}:00:00.000Z`,
      } as Partial<OrchestrationV2ThreadShell>);
    // C was created first and dragged last, so only its key places it after B.
    const [a, b, c] = [member("a", "a0", "2"), member("b", "a1", "3"), member("c", "a2", "1")];
    const partition = partitionThreadList({
      threads: [a, b, settle(c, NOW, true)].map((thread) => ({
        ...thread,
        environmentId: "env-a" as OrchestrationV2ThreadShell["environmentId"],
        projectId: "project-a" as OrchestrationV2ThreadShell["projectId"],
        updatedAt: "2026-04-10T00:00:00.000Z",
        archivedAt: null,
        lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: thread.id },
      })) as unknown as Parameters<typeof partitionThreadList>[0]["threads"],
      now: "2026-04-10T12:00:00.000Z",
    });
    expect(partition.activeThreads.map((thread) => thread.id)).toEqual(["a", "b", "c"]);
  });
});
