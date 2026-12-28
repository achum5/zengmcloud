import { assert, describe, test, vi } from "vitest";
import { syncRunId } from "./instanceOwner.ts";
import { runIsGone } from "./runAlive.ts";

// A device's held locks, as navigator.locks.query() lists them.
const locksHolding = (...runs: string[]) => {
	const held = new Set(runs.map((run) => `zengm-sync-run:${run}`));
	return {
		request: (name: string) => {
			held.add(name);
			return new Promise<unknown>(() => {});
		},
		query: async () => ({ held: [...held].map((name) => ({ name })) }),
	};
};

describe("runIsGone", () => {
	test("a run whose lock is gone, while this run's own shows: gone", async () => {
		assert.isTrue(await runIsGone("old-run", locksHolding(syncRunId())));
	});

	test("a run still holding its lock (alive, frozen, another tab): not gone", async () => {
		assert.isFalse(
			await runIsGone("old-run", locksHolding(syncRunId(), "old-run")),
		);
	});

	test("this run's own lock not showing (not granted yet, another device's list): can't tell", async () => {
		assert.isFalse(await runIsGone("old-run", locksHolding()));
	});

	test("no Web Locks, or a query that fails: can't tell", async () => {
		assert.isFalse(await runIsGone("old-run", undefined));
		assert.isFalse(
			await runIsGone("old-run", {
				request: async () => undefined,
				query: async () => {
					throw new Error("SecurityError");
				},
			}),
		);
	});

	test("this run is never gone to itself", async () => {
		assert.isFalse(await runIsGone(syncRunId(), locksHolding(syncRunId())));
	});

	test("holdRunLock takes this run's lock, and only once", async () => {
		// (Another test file in the same process may have taken it.)
		vi.resetModules();
		const { holdRunLock, runIsGone } = await import("./runAlive.ts");
		const { syncRunId } = await import("./instanceOwner.ts");
		const names: string[] = [];
		const locks = {
			request: (name: string) => {
				names.push(name);
				return new Promise<unknown>(() => {});
			},
			query: async () => ({ held: names.map((name) => ({ name })) }),
		};
		holdRunLock(locks);
		holdRunLock(locks);
		assert.deepStrictEqual(names, [`zengm-sync-run:${syncRunId()}`]);
		assert.isTrue(await runIsGone("old-run", locks));
	});
});
