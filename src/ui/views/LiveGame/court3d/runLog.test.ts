import { describe, expect, test, vi } from "vitest";

describe("the 3D log kept as a game comes up", () => {
	test("a run's first lines kept within a second, on their own; read back with the runs before", async () => {
		vi.useFakeTimers();
		const store = new Map<string, string>();
		vi.stubGlobal("localStorage", {
			getItem: (k: string) => store.get(k) ?? null,
			setItem: (k: string, v: string) => store.set(k, v),
			removeItem: (k: string) => store.delete(k),
		});
		try {
			vi.resetModules();
			const a = await import("./runLog.ts");
			a.logRun("first");
			a.logLine("one");
			vi.advanceTimersByTime(10);
			a.logRun("second");
			a.logLine("two");
			// (Not yet: within QUICK_MS.)
			expect(store.get("court3dLogNow") ?? "").not.toContain("two");
			vi.advanceTimersByTime(1000);
			expect(store.get("court3dLogNow")).toContain("two");
			// (The runs before not written again for it.)
			expect(store.get("court3dLog")).not.toContain("two");

			// The page gone and loaded again: both runs, each line.
			vi.resetModules();
			const b = await import("./runLog.ts");
			const text = b.logText();
			expect(text).toContain("first");
			expect(text).toContain("one");
			expect(text).toContain("second");
			expect(text).toContain("two");
			expect(text.indexOf("second")).toBeLessThan(text.indexOf("first"));

			// (More than there is room for: the latest runs, whole.)
			for (const name of ["long", "longer", "last"]) {
				b.logRun(name);
				b.logLine("x".repeat(300_000));
			}
			const most = b.logText();
			expect(most.length).toBeLessThan(710_000);
			expect(most).toContain("last");
			expect(most).toContain("longer");
			expect(most).not.toContain("long ·");
		} finally {
			vi.unstubAllGlobals();
			vi.useRealTimers();
		}
	});
});
