import { afterEach, assert, describe, test, vi } from "vitest";
import {
	betweenFrames,
	frameDrawn,
	onBetweenFailed,
	nextFrameAt,
	screenFrame,
} from "./betweenFrames.ts";

// A screen refreshing every `refreshMs` for a second: the game draws on
// every refresh at least 1000/60 - 3 ms after its last (like pace.ts),
// taking `gameMs` of the page's time; one piece of work after another is
// asked for, each taking `pieceMs`. The clock is the test's own. Returns
// how many pieces were done, in how many of the game's frames, and the
// latest any of the game's frames began after it was due (a refresh of a
// fast screen's in between, with no frame of the game's to draw, may wait
// on them: nothing on the screen changes then).
const run = async (refreshMs: number, gameMs: number, pieceMs: number) => {
	let clock = 0;
	vi.spyOn(performance, "now").mockImplementation(() => clock);
	let waiting: ((t: number) => void)[] = [];
	vi.stubGlobal("requestAnimationFrame", (cb: (t: number) => void) => {
		waiting.push(cb);
		return 0;
	});
	const ask = betweenFrames();
	let pieces = 0;
	const frames = new Set<number>();
	let gameAt = -Infinity;
	let late = 0;
	let on = false;
	let stop = false;
	const again = () => {
		if (stop) {
			return;
		}
		clock += pieceMs;
		if (on) {
			pieces += 1;
			frames.add(gameAt);
		}
		ask(again);
	};
	ask(again);
	// (A second to settle in - the screen's refreshes measured - then one
	// counted.)
	for (let n = 0; n * refreshMs < 2000; n++) {
		const at = n * refreshMs;
		on = at >= 1000;
		// (The refresh comes when it is due, or when the page is free.)
		clock = Math.max(clock, at);
		screenFrame(at);
		if (at - gameAt >= 1000 / 60 - 3) {
			late = Math.max(late, on ? clock - at : 0);
			gameAt = at;
			frameDrawn(at, 1000 / 60);
			clock += gameMs;
		}
		const now = waiting;
		waiting = [];
		for (const cb of now) {
			cb(at);
		}
		// The setTimeout(0) after each refresh.
		await new Promise((resolve) => setTimeout(resolve, 0));
	}
	// (What is left let finish, nothing more asked for.)
	stop = true;
	for (let t = 5000; waiting.length > 0; t += 1000) {
		clock = t;
		const now = waiting;
		waiting = [];
		for (const cb of now) {
			cb(t);
		}
		await new Promise((resolve) => setTimeout(resolve, 0));
	}
	return { pieces, frames: frames.size, late };
};

describe("betweenFrames", () => {
	afterEach(() => {
		vi.restoreAllMocks();
		vi.unstubAllGlobals();
	});

	test("the game's next frame due on the screen's first refresh a game frame on", () => {
		for (const [hz, want] of [
			[60, 1000 / 60],
			[120, 1000 / 60],
			[144, 2000 / 144],
			[240, 1000 / 60],
		] as const) {
			for (let i = 0; i <= 40; i++) {
				screenFrame((i * 1000) / hz);
			}
			frameDrawn(0, 1000 / 60);
			assert.closeTo(nextFrameAt(0), want, 0.05, `${hz} Hz`);
		}
	});

	test("as many pieces as fit after each of the game's frames, at 60, 120 and 240 Hz", async () => {
		for (const hz of [60, 120, 240]) {
			// (16.7 ms a frame, 5 of it the game's, 3 kept back: 8.7 ms, four
			// pieces of 2.)
			const r = await run(1000 / hz, 5, 2);
			assert.isAtLeast(r.frames, 55, `${hz} Hz`);
			assert.isAtMost(r.frames, 61, `${hz} Hz`);
			assert.isAtLeast(r.pieces / r.frames, 3.5, `${hz} Hz`);
			assert.isAtMost(r.pieces / r.frames, 4.5, `${hz} Hz`);
			// (And the game's frames never late for them.)
			assert.isAtMost(r.late, 0.01, `${hz} Hz`);
		}
	});

	test("a piece that never fits still goes, a few frames apart", async () => {
		// (14 ms of a 16.7 ms frame the game's: no time for a piece of 3.)
		const r = await run(1000 / 60, 14, 3);
		assert.isAtLeast(r.pieces, 12);
		assert.isAtMost(r.pieces, 16);
	});
	test("a piece that fails stops nothing waiting behind it", async () => {
		vi.stubGlobal("requestAnimationFrame", undefined);
		const said = vi.spyOn(console, "error").mockImplementation(() => {});
		const told: string[] = [];
		onBetweenFailed((what) => told.push(what));
		const fails = betweenFrames();
		const other = betweenFrames(1);
		let ran = 0;
		fails(() => {
			throw new Error("his step would not work out");
		});
		other(() => {
			ran += 1;
		});
		await new Promise((resolve) => setTimeout(resolve, 100));
		// (And the line goes on after it: asked for again, done.)
		other(() => {
			ran += 1;
		});
		await new Promise((resolve) => setTimeout(resolve, 100));
		assert.strictEqual(ran, 2);
		assert.deepEqual(told, ["Error: his step would not work out"]);
		assert.strictEqual(said.mock.calls.length, 1);
		onBetweenFailed(undefined);
	});
});
