import { describe, expect, test } from "vitest";
import {
	foldWatchSnapshot,
	WATCH_STALE_MS,
	watchingTids,
} from "./liveWatchers.ts";

const watch = { gid: 7, startedAt: 1000 };
const entry = (tid: number, at: number, w = watch) => ({ ...w, tid, at });

describe("liveWatchers", () => {
	test("a beat counts from when this device sees it change, not the watcher's clock", () => {
		// (The watcher's clock is an hour behind: still watching.)
		let heard = foldWatchSnapshot(new Map(), { a: entry(3, 5) }, 100_000);
		expect(watchingTids(heard, watch, "me", 100_000)).toEqual([3]);

		// The same beat seen again later does not refresh it...
		heard = foldWatchSnapshot(heard, { a: entry(3, 5) }, 120_000);
		expect(
			watchingTids(heard, watch, "me", 100_000 + WATCH_STALE_MS + 1),
		).toEqual([]);

		// ...a new one does.
		heard = foldWatchSnapshot(heard, { a: entry(3, 25) }, 140_000);
		expect(
			watchingTids(heard, watch, "me", 100_000 + WATCH_STALE_MS + 1),
		).toEqual([3]);
	});

	test("only this broadcast, not this device, each team once, cleared entries gone", () => {
		const heard = foldWatchSnapshot(
			new Map(),
			{
				a: entry(3, 1),
				b: entry(3, 2), // (same team, second device)
				c: entry(5, 1, { gid: 7, startedAt: 999 }), // last game's
				d: entry(6, 1, { gid: 8, startedAt: 1000 }), // another game
				me: entry(9, 1),
				e: null,
				f: { junk: true },
				g: entry(4, 1),
			},
			0,
		);
		expect(watchingTids(heard, watch, "me", 10)).toEqual([3, 4]);

		const after = foldWatchSnapshot(heard, { g: entry(4, 1) }, 20);
		expect(watchingTids(after, watch, "me", 30)).toEqual([4]);
	});
});
