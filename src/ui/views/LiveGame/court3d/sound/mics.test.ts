import { assert, describe, test } from "vitest";
import type { BallSeg, CourtTimeline } from "../director.ts";
import { floorRoll, OUT_CAP, roomOnFloor } from "../floorRoll.ts";
import { COURT_W } from "../geometry.ts";
import { compile } from "../testGame.ts";
import { ballIn } from "./cues.ts";
import { crowdOf } from "./crowd.ts";
import { floorGain, hallGain } from "./gains.ts";
import { lineMicsAt, micsAt } from "./mics.ts";
import { LINE_LET_GO, stopAt, stopsOf } from "./stops.ts";

describe("game sound: a stop in play, and the microphones over it", () => {
	const { tl } = compile("sound", 140);
	const stops = stopsOf(tl);

	test("from a whistle to the ball back in, or the last free throw up", () => {
		assert.isAbove(stops.length, 5);
		for (const [k, [a, b]] of stops.entries()) {
			assert.isAbove(b, a);
			assert.isAtLeast(a, stops[k - 1]?.[1] ?? 0);
			assert.strictEqual(stopAt(tl, (a + b) / 2), stops[k]);
		}
		// (Every free throw but the last of a trip is inside one.)
		for (const l of tl.beats) {
			if (l.type === "ft" || l.type === "missFt") {
				const t = l.actionStart - LINE_LET_GO - 1;
				const s = stopAt(tl, t);
				assert.isTrue(s !== undefined && t < s[1]);
			}
		}
	});

	test("up in play, down over a stop, up again as the ball comes in", () => {
		for (const [a, b] of stops) {
			assert.strictEqual(micsAt(tl, a), 1);
			assert.strictEqual(micsAt(tl, b), 1);
			if (b - a > 8000) {
				assert.approximately(micsAt(tl, a + 4500), 0, 0.01);
			}
		}
		// (Never a jump: a frame's worth at most a few hundredths.)
		let was = micsAt(tl, 0);
		for (let t = 0; t < Math.min(tl.end, 600_000); t += 16) {
			const now = micsAt(tl, t);
			assert.isAtMost(Math.abs(now - was), 0.03);
			was = now;
		}
		assert.strictEqual(floorGain(1), 1);
		assert.strictEqual(hallGain(1), 1);
		// (The floor's pulled down, never off; the building stays.)
		assert.isBelow(floorGain(0), hallGain(0));
		assert.isAbove(floorGain(0), 0.25);
	});

	test("the shooter's own basket open while he is at the line", () => {
		const { lines } = crowdOf(tl);
		const l = lines[0]!;
		assert.strictEqual(lineMicsAt(lines, (l.a + l.b) / 2), 1);
		assert.strictEqual(lineMicsAt(lines, l.a - 1000), 0);
	});
});

describe("game sound: the ball into the front row", () => {
	const at = { x: COURT_W - 6, y: 20, z: 0.39 };
	const hit = (v: number) => {
		const free = floorRoll(
			{ x: v, y: 0, z: -12 },
			roomOnFloor(at, 1, 0, -OUT_CAP),
			4,
			true,
		);
		const seg: BallSeg = {
			kind: "bounce",
			t0: 1000,
			t1: 5000,
			from: at,
			to: { x: COURT_W + OUT_CAP, y: 20 },
			hops: 2,
			h0: 1,
			free,
		};
		const tl = { ball: [seg], tracks: new Map(), fx: [], beats: [] };
		return ballIn(tl as unknown as CourtTimeline, 0, Infinity).filter(
			(c) => c.kind === "body" || c.dull !== undefined,
		);
	};

	test("a dull thump there, harder the faster it was going", () => {
		const slow = hit(16);
		const fast = hit(35);
		assert.strictEqual(slow.length, 2);
		assert.strictEqual(fast.length, 2);
		assert.isAbove(fast[0]!.hard, slow[0]!.hard);
		assert.isBelow(fast[0]!.t, slow[0]!.t);
		assert.isAbove(fast[0]!.x!, COURT_W + 3);
	});
});
