import { afterEach, assert, describe, test, vi } from "vitest";
import {
	betweenFrames,
	dueNow,
	frameDrawn,
	nextFrameAt,
	screenFrame,
} from "./betweenFrames.ts";

// (What the game's log is told - see the piece that fails, below.)
const logged = vi.hoisted(() => [] as string[]);
vi.mock("./runLog.ts", () => ({
	logLine: (text: string) => {
		logged.push(text);
	},
}));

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
	test("work the picture is held on goes first, every frame, with no time to spare - the rest still done", async () => {
		// (A phone with no time left after the game's frames: 15 of a 16.7
		// ms frame its own. Twenty heads asked for, each asking for another
		// as it is done, 3 ms each; the men made ahead a sliver at a time,
		// each asking for the next, the picture held black on them or not.)
		const men = async (holding: boolean) => {
			let clock = 0;
			vi.spyOn(performance, "now").mockImplementation(() => clock);
			let waiting: ((t: number) => void)[] = [];
			vi.stubGlobal("requestAnimationFrame", (cb: (t: number) => void) => {
				waiting.push(cb);
				return 0;
			});
			const heads = betweenFrames();
			const sliver = betweenFrames(1, () => holding);
			let stop = false;
			let headsDone = 0;
			let slivers = 0;
			const head = () => {
				clock += 3;
				headsDone += 1;
				if (!stop) {
					heads(head);
				}
			};
			const man = () => {
				clock += 1;
				slivers += 1;
				if (!stop) {
					sliver(man);
				}
			};
			for (let i = 0; i < 20; i++) {
				heads(head);
			}
			sliver(man);
			let frames = 0;
			for (let n = 0; n < 120; n++) {
				const at = (n * 1000) / 60;
				clock = Math.max(clock, at);
				screenFrame(at);
				frameDrawn(at, 1000 / 60);
				frames += 1;
				clock += 15;
				const now = waiting;
				waiting = [];
				for (const cb of now) {
					cb(at);
				}
				await new Promise((resolve) => setTimeout(resolve, 0));
			}
			stop = true;
			// (What is left let run out.)
			for (let t = 10_000; waiting.length > 0; t += 1000) {
				clock = t;
				const now = waiting;
				waiting = [];
				for (const cb of now) {
					cb(t);
				}
				await new Promise((resolve) => setTimeout(resolve, 0));
			}
			vi.restoreAllMocks();
			vi.unstubAllGlobals();
			return { perFrame: slivers / frames, heads: headsDone };
		};
		const held = await men(true);
		const not = await men(false);
		// (Held on: a sliver every frame. Not: turn about with the heads, one
		// every few.)
		assert.isAtLeast(held.perFrame, 0.95);
		assert.isBelow(not.perFrame, 0.4);
		// (And the heads go on meanwhile, the first in line kept waiting long
		// enough going anyway.)
		assert.isAtLeast(held.heads, 25);
	});
	test("one kind asking for more than there is time for keeps no other waiting, and what is not wanted any more takes no turn", async () => {
		// (No time left after the game's frames: 16 of a 16.7 ms frame its own.
		// Twenty pieces of every man's next step asked for each five frames,
		// wanted till the next are; one head's drawing after another.)
		let clock = 0;
		vi.spyOn(performance, "now").mockImplementation(() => clock);
		let waiting: ((t: number) => void)[] = [];
		vi.stubGlobal("requestAnimationFrame", (cb: (t: number) => void) => {
			waiting.push(cb);
			return 0;
		});
		const steps = betweenFrames();
		const heads = betweenFrames();
		let step = 0;
		let stale = 0;
		let stepsDone = 0;
		let headsDone = 0;
		let stop = false;
		const head = () => {
			clock += 1;
			headsDone += 1;
			if (!stop) {
				heads(head);
			}
		};
		heads(head);
		for (let n = 0; n < 300; n++) {
			const at = (n * 1000) / 60;
			clock = Math.max(clock, at);
			if (n % 5 === 0) {
				step += 1;
				const mine = step;
				for (let i = 0; i < 20; i++) {
					steps(
						() => {
							clock += 1;
							stepsDone += 1;
							stale += mine === step ? 0 : 1;
						},
						() => mine === step,
					);
				}
			}
			screenFrame(at);
			frameDrawn(at, 1000 / 60);
			clock += 16;
			const now = waiting;
			waiting = [];
			for (const cb of now) {
				cb(at);
			}
			await new Promise((resolve) => setTimeout(resolve, 0));
		}
		// (A turn every few frames, all through: it was none after the first
		// second.)
		assert.isAtLeast(headsDone, 60);
		assert.isAtLeast(stepsDone, 60);
		assert.strictEqual(stale, 0);
		stop = true;
		step += 1;
		for (let t = 20_000; waiting.length > 0; t += 1000) {
			clock = t;
			const now = waiting;
			waiting = [];
			for (const cb of now) {
				cb(t);
			}
			await new Promise((resolve) => setTimeout(resolve, 0));
		}
	});
	test("what has to be done in time goes a share a turn, none of it late", () => {
		// (Eleven pieces wanted within four turns: three, three, three, two.)
		let left = Array.from({ length: 11 }, () => 4);
		const went: number[] = [];
		for (let turn = 1; turn <= 4; turn++) {
			const n = dueNow(left, turn);
			went.push(n);
			left = left.slice(n);
		}
		assert.deepEqual(went, [3, 3, 3, 2]);
		// (Some of an earlier lot still there: those first.)
		assert.strictEqual(dueNow([5, 5, 8, 8, 8, 8], 5), 2);
		assert.strictEqual(dueNow([], 5), 0);
		assert.strictEqual(dueNow([3, 3], 5), 2);
	});

	test("and goes with no time left after a frame for any of it", async () => {
		let clock = 0;
		vi.spyOn(performance, "now").mockImplementation(() => clock);
		let waiting: ((t: number) => void)[] = [];
		vi.stubGlobal("requestAnimationFrame", (cb: (t: number) => void) => {
			waiting.push(cb);
			return 0;
		});
		const went: number[] = [];
		let frame = 0;
		const ask = betweenFrames();
		for (let k = 0; k < 8; k++) {
			ask(
				() => {
					clock += 1;
					went.push(frame);
				},
				undefined,
				4,
			);
		}
		for (; frame < 4; frame++) {
			const at = 10_000 + (frame * 1000) / 60;
			clock = at;
			screenFrame(at);
			frameDrawn(at, 1000 / 60);
			// (The game's own frame, all there is and more.)
			clock += 17;
			const now = waiting;
			waiting = [];
			for (const cb of now) {
				cb(at);
			}
			await new Promise((resolve) => setTimeout(resolve, 0));
		}
		assert.deepEqual(went, [0, 0, 1, 1, 2, 2, 3, 3]);
	});

	// (Frames with nothing left of them after the game's own: what went in each
	// of the pieces asked for as it began.)
	const frames = async (n: number, begins: (frame: number) => void) => {
		let clock = 0;
		vi.spyOn(performance, "now").mockImplementation(() => clock);
		let waiting: ((t: number) => void)[] = [];
		vi.stubGlobal("requestAnimationFrame", (cb: (t: number) => void) => {
			waiting.push(cb);
			return 0;
		});
		for (let frame = 0; frame < n; frame++) {
			const at = 20_000 + (frame * 1000) / 60;
			clock = at;
			begins(frame);
			screenFrame(at);
			frameDrawn(at, 1000 / 60);
			clock += 17;
			const now = waiting;
			waiting = [];
			for (const cb of now) {
				cb(at);
			}
			await new Promise((resolve) => setTimeout(resolve, 0));
		}
	};

	test("what is wanted soonest first, not first asked for: a step due in two frames behind a cut's pieces due in ten", async () => {
		const went: string[][] = Array.from({ length: 10 }, () => []);
		let on = 0;
		const cuts = betweenFrames();
		const steps = betweenFrames();
		await frames(10, (frame) => {
			on = frame;
			if (frame === 0) {
				for (let k = 0; k < 30; k++) {
					cuts(() => went[on]!.push("cut"), undefined, 10);
				}
				for (let k = 0; k < 2; k++) {
					steps(() => went[on]!.push("step"), undefined, 2);
				}
			}
		});
		assert.deepEqual(
			went.map((x) => x.filter((y) => y === "step").length),
			[2, 0, 0, 0, 0, 0, 0, 0, 0, 0],
		);
		// (No frame with many more of them than the rest.)
		assert.strictEqual(went.flat().length, 32);
		assert.isTrue(went.every((x) => x.length >= 2 && x.length <= 4));
	});

	test("the turns there are counted again as they go by: the cut nearer than it was, and far off again", async () => {
		const went = Array.from({ length: 8 }, () => 0);
		let on = 0;
		let left = 20;
		const cuts = betweenFrames();
		await frames(8, (frame) => {
			on = frame;
			if (frame === 0) {
				for (let k = 0; k < 40; k++) {
					cuts(
						() => {
							went[on]! += 1;
						},
						undefined,
						() => left,
					);
				}
			}
			// (Two a frame of twenty; then only three frames there are of it.)
			left = frame < 4 ? 20 - frame : 3 - (frame - 4);
		});
		assert.deepEqual(went, [2, 2, 2, 2, 11, 11, 10, 0]);
	});

	test("a piece that fails stops nothing waiting behind it", async () => {
		vi.stubGlobal("requestAnimationFrame", undefined);
		const said = vi.spyOn(console, "error").mockImplementation(() => {});
		logged.length = 0;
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
		assert.deepEqual(logged, [
			"work between frames failed: Error: his step would not work out",
		]);
		assert.strictEqual(said.mock.calls.length, 1);
	});
});
