import { assert, describe, test } from "vitest";
import { handsOnTheWayOut } from "./closeHands.ts";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import type { Pt } from "./geometry.ts";

// A HAND UP ON THE WAY OUT (see closeHands.ts): a man running out at one who
// has just caught it out there.

const CATCHER = { x: 64, y: 25 };
const man = (pid: number, team: 0 | 1, from: Pt, to?: Pt): Track => ({
	pid,
	team,
	start: from,
	moves: to ? [{ t0: 1400, t1: 2600, from, to, anim: "run" }] : [],
	acts: [],
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});
// Thrown at 1300, caught at 2000; held till `off`.
const caught = (make: (pid: number) => Track, off = 6000, acts: Act[] = []) => {
	const them = Array.from({ length: 200 }, (_, i) => {
		const tr = make(i + 10);
		tr.acts = acts.map((a) => ({ ...a }));
		return tr;
	});
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 2, style: "hold" },
		{ kind: "fly", t0: 1300, t1: 2000, from: { pid: 2 }, to: { pid: 1 } },
		{ kind: "hold", t0: 2000, pid: 1, style: "hold" },
		{ kind: "fly", t0: off, t1: off + 700, from: { pid: 1 }, to: { pid: 2 } },
	];
	const tl = {
		tracks: new Map(
			[man(1, 0, CATCHER), man(2, 0, { x: 60, y: 5 }), ...them].map((tr) => [
				tr.pid,
				tr,
			]),
		),
		ball,
	} as unknown as CourtTimeline;
	handsOnTheWayOut(tl, () => 0.5);
	return them;
};
const out = (pid: number) => man(pid, 1, { x: 79, y: 25 }, { x: 67.5, y: 25 });

describe("a hand up on the way out", () => {
	test("running out at him: about half, up as he gets there and down again", () => {
		const up = caught(out).filter((tr) => tr.acts.length > 0);
		assert.isAbove(up.length, 80);
		assert.isBelow(up.length, 150);
		for (const { acts } of up) {
			assert.strictEqual(acts.length, 1);
			assert.include(["contest", "contestTwo", "contestFace"], acts[0]!.anim);
			assert.isAbove(acts[0]!.t0, 1750);
			assert.isBelow(acts[0]!.t0, 2600);
			assert.isBelow(acts[0]!.t1, 3700);
			assert.isUndefined(acts[0]!.jump);
		}
	});

	test("stood off him, or on him already: not at all", () => {
		for (const x of [68, 76]) {
			for (const tr of caught((pid) => man(pid, 1, { x, y: 25 }))) {
				assert.isEmpty(tr.acts);
			}
		}
	});

	test("up at the shot already: the one hand, up sooner", () => {
		const shot: Act = {
			t0: 2700,
			t1: 3500,
			anim: "contest",
			look: CATCHER,
			jump: [0.25, 0.75, 1],
		};
		const them = caught(out, 2900, [shot]);
		const sooner = them.filter((tr) => tr.acts[0]!.t0 < shot.t0);
		assert.isAbove(sooner.length, 80);
		for (const { acts } of sooner) {
			assert.strictEqual(acts.length, 1);
			const a = acts[0]!;
			// (Off the floor when he was.)
			assert.closeTo(a.t0 + a.jump![0] * (a.t1 - a.t0), 2900, 1e-6);
			assert.closeTo(a.t0 + a.jump![1] * (a.t1 - a.t0), 3300, 1e-6);
		}
	});
});
