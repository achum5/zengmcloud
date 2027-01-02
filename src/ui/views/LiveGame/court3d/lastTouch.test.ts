import { assert, describe, test } from "vitest";
import { upAtTheBoard } from "./boardJumps.ts";
import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { runSpotOf } from "./evaluate.ts";
import { hopsDown, hopsWhen } from "./floorRoll.ts";
import type { Pt } from "./geometry.ts";
import { lastTouches } from "./lastTouch.ts";
import { compile } from "./testGame.ts";

// WHO SENDS A MISS OUT OF BOUNDS (see lastTouch.ts).

const base = compile("a", 4).tl;
const OFF = 5000;
const OUT = { x: 70, y: 52 };
// A miss off the rim, out off a man of team 1 (`meant`, pid 1), and the men as they are.
const miss = (men: { team: 0 | 1; at: Pt; off?: true }[]) => {
	const tracks = men.map(({ team, at, off }, i): Track => ({
		pid: i + 1,
		team,
		start: at,
		moves: [],
		acts: [],
		arms: [],
		faces: [],
		looks: [],
		shown: [[0, !off]],
	}));
	const v = { x: -9, y: 3, z: 6 };
	const rim = { x: 88, y: 25, z: 10.3 };
	const at = (s: number) => ({
		x: rim.x + v.x * s,
		y: rim.y + v.y * s,
		z: rim.z + v.z * s - 16.1 * s * s,
	});
	const tip = at(0.5);
	const ball: BallSeg[] = [
		{ kind: "hold", t0: OFF - 2000, pid: 1, style: "hold" },
		{
			kind: "path",
			t0: OFF - 200,
			t1: OFF,
			pts: [at(-0.02), at(0)].flatMap((p) => [p.x, p.y, p.z]),
			v0: { x: 0, y: 0, z: 0 },
			roll0: 0,
			spin: 0,
		},
		{ kind: "fly", t0: OFF, t1: OFF + 500, from: rim, to: tip, by: 1 },
		{
			kind: "bounce",
			t0: OFF + 500,
			t1: OFF + 2500,
			from: tip,
			to: OUT,
			hops: 2,
			h0: 2,
			last: 1,
		},
		{ kind: "rest", t0: OFF + 2500, at: { ...OUT, z: 0.4 } },
	];
	const tl = {
		...base,
		tracks: new Map(tracks.map((tr) => [tr.pid, tr])),
		ball,
		fx: [],
		beats: [],
		shots: [],
		tension: [],
		fast: [],
		cuts: [],
		end: 20_000,
	} as unknown as CourtTimeline;
	lastTouches(tl, () => 0.5);
	const i = tl.ball.findIndex((s) => s.kind === "bounce");
	const touch = tl.ball[i - 1]!;
	assert(touch.kind === "fly" && !("pid" in touch.to));
	const P = runSpotOf(tl.tracks.get(touch.by!)!, touch.t1);
	return {
		tl,
		by: touch.by!,
		near: Math.hypot(P.x - touch.to.x, P.y - touch.to.y),
		out: tl.ball[i]!,
	};
};

describe("a miss out of bounds", () => {
	test("goes off a man of the side that loses it who can be there, not the one meant to be", () => {
		const { tl, by, near, out } = miss([
			{ team: 1, at: { x: 60, y: 10 } },
			{ team: 0, at: { x: 83.5, y: 26.5 } },
			{ team: 1, at: { x: 82, y: 30 } },
			{ team: 1, at: { x: 84, y: 26 }, off: true },
		]);
		assert.strictEqual(by, 3);
		assert.isBelow(near, 2);
		assert(out.kind === "bounce");
		assert.deepStrictEqual(out.to, OUT);
		// (And nobody is given it in his place as the others go up at it.)
		const went = upAtTheBoard(tl, () => 0.5);
		assert.deepStrictEqual(
			went.filter((u) => u.tips).map((u) => u.pid),
			tl.tracks.get(3)!.acts.some((a) => a.anim === "rebound") ? [3] : [],
		);
	});

	test("is over the line when it was to be", () => {
		const over = (s: BallSeg, hi: number) => {
			assert(s.kind === "bounce");
			const w = (hi - s.from.y) / (s.to.y - s.from.y);
			const { downs } = hopsDown(s, s.from.z);
			return s.t0 + hopsWhen(downs, s.t1 - s.t0, true, w);
		};
		const a = miss([{ team: 1, at: { x: 60, y: 10 } }]);
		const b = miss([{ team: 1, at: { x: 83.5, y: 26.5 } }]);
		assert.isBelow(a.near, 2.5);
		assert.isBelow(b.near, 2);
		assert.approximately(over(a.out, 50), over(b.out, 50), 1);
	});
});
