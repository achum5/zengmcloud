import { describe, expect, test } from "vitest";
import { holdReloads, liveGamePlaying, whenNoLiveGame } from "./freshReload.ts";

describe("whenNoLiveGame", () => {
	test("runs at once with no live game playing", () => {
		let ran = 0;
		whenNoLiveGame(() => {
			ran += 1;
		});
		expect(ran).toBe(1);
	});

	test("waits for every live game playing to be over", () => {
		const a = holdReloads();
		const b = holdReloads();
		expect(liveGamePlaying()).toBe(true);
		let ran = 0;
		whenNoLiveGame(() => {
			ran += 1;
		});
		a();
		// (Over twice is over once.)
		a();
		expect(ran).toBe(0);
		b();
		expect(ran).toBe(1);
		expect(liveGamePlaying()).toBe(false);
		// Asked again with nothing playing: at once, the first not run twice.
		whenNoLiveGame(() => {
			ran += 1;
		});
		expect(ran).toBe(2);
	});
});
