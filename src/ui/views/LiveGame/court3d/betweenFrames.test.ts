import { afterEach, assert, describe, test, vi } from "vitest";
import { betweenFrames, frameDrawn } from "./betweenFrames.ts";

// A screen refreshing every `refreshMs` for one second: the game draws on
// every refresh at least 1000/60 - 3 ms after its last (like pace.ts), and a
// helper keeps asking for its next turn. Returns the helper's turns.
const turnsIn = async (refreshMs: number) => {
	let now = 0;
	let waiting: ((t: number) => void)[] = [];
	vi.stubGlobal("requestAnimationFrame", (cb: (t: number) => void) => {
		waiting.push(cb);
		return 0;
	});
	const ask = betweenFrames();
	let turns = 0;
	const again = () => {
		turns += 1;
		ask(again);
	};
	ask(again);
	let gameAt = -Infinity;
	for (; now < 1000; now += refreshMs) {
		if (now - gameAt >= 1000 / 60 - 3) {
			gameAt = now;
			frameDrawn(now);
		}
		const run = waiting;
		waiting = [];
		for (const cb of run) {
			cb(now);
		}
		// The setTimeout(0) after each refresh.
		await new Promise((resolve) => setTimeout(resolve, 0));
	}
	return turns;
};

describe("betweenFrames", () => {
	afterEach(() => {
		vi.unstubAllGlobals();
	});

	test("one turn a refresh on a 60 Hz screen", async () => {
		const turns = await turnsIn(1000 / 60);
		assert.isAtLeast(turns, 58);
		assert.isAtMost(turns, 61);
	});

	test("one turn a game frame on a 240 Hz screen, not one a refresh", async () => {
		const turns = await turnsIn(1000 / 240);
		assert.isAtLeast(turns, 55);
		assert.isAtMost(turns, 61);
	});

	test("one turn a game frame on a 120 Hz screen", async () => {
		const turns = await turnsIn(1000 / 120);
		assert.isAtLeast(turns, 55);
		assert.isAtMost(turns, 61);
	});
});
