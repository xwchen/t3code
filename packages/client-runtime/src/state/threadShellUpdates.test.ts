import { EnvironmentId, ThreadId, type OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { presentThreadShell } from "./models.ts";
import { v2ThreadShell } from "./orchestrationV2TestFixtures.ts";
import { partitionThreadList } from "./threadList.ts";
import { settle, unsettle } from "./threadShellUpdates.ts";

const NOW = DateTime.makeUnsafe("2026-04-10T12:00:00.000Z");

function shell(overrides: Partial<OrchestrationV2ThreadShell>): OrchestrationV2ThreadShell {
  return { ...v2ThreadShell, activeOrderKey: "a0", activeOrderAt: NOW, ...overrides };
}

function member(id: string, hour: number, activeOrderKey: string) {
  return shell({
    id: ThreadId.make(id),
    group: { id: "g", name: "G" },
    activeOrderKey,
    createdAt: DateTime.makeUnsafe(`2026-04-10T0${hour}:00:00.000Z`),
  });
}

function activeIds(rows: OrchestrationV2ThreadShell[], workingShelfEnabled: boolean) {
  return partitionThreadList({
    threads: rows.map((row) => presentThreadShell(EnvironmentId.make("env-a"), row)),
    now: DateTime.formatIso(NOW),
    workingShelfEnabled,
  }).activeThreads.map((row) => row.id);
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
    const [a, b, c] = [member("a", 2, "a0"), member("b", 3, "a1"), member("c", 1, "a2")];
    expect(activeIds([a, b, settle(c, NOW, true)], false)).toEqual(["a", "b", "c"]);
  });

  it("keeps the dragged member and group positions on reopen with either Working setting", () => {
    const a = member("A", 1, "m");
    const b = member("B", 2, "t");
    const c = member("C", 3, "p");
    const other = { ...member("H", 4, "f"), group: { id: "h", name: "H" } };
    const done = (row: OrchestrationV2ThreadShell) => settle(row, NOW, true);
    const reopen = (row: OrchestrationV2ThreadShell) =>
      unsettle({ reason: "user" })(row, DateTime.add(NOW, { hours: 1 }), true);
    for (const working of [false, true]) {
      expect(activeIds([a, done(b), c, other], working)).toEqual(["H", "A", "C", "B"]);
      for (const activeOrderAt of [NOW, null]) {
        const reopened = reopen(done({ ...b, activeOrderAt }));
        expect(activeIds([a, reopened, c, other], working)).toEqual(["H", "A", "C", "B"]);
      }
      const closed = [done(a), done(b), done(c), other];
      expect(activeIds(closed, working)).toEqual(["H"]);
      expect(activeIds([reopen(closed[0]!), ...closed.slice(1)], working)).toEqual([
        "H",
        "A",
        "C",
        "B",
      ]);
    }
  });
});
