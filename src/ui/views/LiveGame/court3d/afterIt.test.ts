import { assert, describe, test } from "vitest";
import { afterTheBall } from "./afterIt.ts";
import type { BallSeg, CourtTimeline, Move, Track } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import { compile } from "./testGame.ts";

// A ball knocked out of a man's hands and down on the floor, over to one of
// theirs; a mate of each so far from it, and two with nothing to do with it.
const base = compile("a", 4).tl;
const END = 20_000;
const FREE = 1500;
const HAD = 2700;
const LOST = 1;
const GETS = 2;
const AT = { x: 60, y: 25 };
const man = (pid: number, team: 0 | 1, at: Pt): Track => ({
	pid,
	team,
	start: at,
	moves: [{ t0: 0, t1: END, from: at, to: at, anim: "walk" }] as Move[],
	acts: [],
	arms: [],
	faces: [[0, 1]],
	looks: [],
	shown: [[0, true]],
});
const knocked = (late: number, others: [number, Pt][]): CourtTimeline => ({
	...base,
	tracks: new Map([
		[LOST, man(LOST, 0, { x: 52, y: 25 })],
		[GETS, man(GETS, 1, { x: 62, y: 25 })],
		...others.map(([pid, at]): [number, Track] => [
			pid,
			man(pid, (pid % 2) as 0 | 1, at),
		]),
	]),
	ball: [
		{ kind: "hold", t0: 0, pid: LOST, style: "hold" },
		{
			kind: "bounce",
			t0: FREE + late,
			t1: HAD + late,
			from: { x: 53, y: 25, z: 3 },
			to: AT,
			hops: 3,
			h0: 1.2,
		},
		{ kind: "hold", t0: HAD + late, pid: GETS, style: "hold" },
	] as BallSeg[],
	fx: [],
	beats: [],
	cuts: [],
	clips: undefined,
	end: END,
});
const level = () => 0.5;
const NEAR: [number, Pt] = [11, { x: 60, y: 35 }];
const FAR: [number, Pt] = [12, { x: 20, y: 40 }];
// (Many such balls: each of them his to go after or not.)
const balls = Array.from({ length: 80 }, (_, i) => i * 70);

describe("3D: a loose ball on the floor", () => {
	test("a man near enough goes after it, not every time; one with no chance at it never", () => {
		let went = 0;
		for (const late of balls) {
			const tl = knocked(late, [NEAR, FAR]);
			const all = afterTheBall(tl, level);
			assert.isFalse(all.some((a) => a.pid === FAR[0] || a.pid === GETS));
			went += all.filter((a) => a.pid === NEAR[0]).length;
		}
		assert.isAbove(went, 0.25 * balls.length);
		assert.isBelow(went, 0.75 * balls.length);
	});

	test("he runs like a man, pulls up clear of whoever has it, and is back where he was going", () => {
		for (const late of balls) {
			const tl = knocked(late, [NEAR]);
			const was = JSON.stringify([tl.ball, tl.fx, tl.beats]);
			const [a] = afterTheBall(tl, level).filter((x) => x.pid === NEAR[0]);
			assert.strictEqual(JSON.stringify([tl.ball, tl.fx, tl.beats]), was);
			if (!a) {
				continue;
			}
			const tr = tl.tracks.get(NEAR[0])!;
			const has = floorSpotOf(tl.tracks.get(GETS)!, HAD)!;
			let nearest = Infinity;
			for (let t = 0; t < 12_000; t += 50) {
				const p = floorSpotOf(tr, t)!;
				const q = floorSpotOf(tr, t + 50)!;
				assert.isBelow(Math.hypot(q.x - p.x, q.y - p.y) * 20, 19);
				nearest = Math.min(nearest, Math.hypot(p.x - has.x, p.y - has.y));
			}
			// (Shoulder to shoulder at the nearest, on his way back past him.)
			assert.isAbove(nearest, 1.5);
			assert.isBelow(nearest, 9);
			const p = floorSpotOf(tr, 12_000)!;
			assert.closeTo(p.x, NEAR[1].x, 0.1);
			assert.closeTo(p.y, NEAR[1].y, 0.1);
		}
	});

	test("nobody runs for one tossed over to the official", () => {
		for (const late of balls) {
			const tl = knocked(late, [NEAR]);
			const t0 = FREE + late;
			tl.ball = [
				tl.ball[0]!,
				{
					kind: "fly",
					t0,
					t1: t0 + 400,
					from: { pid: LOST },
					to: { x: 56, y: 25, z: 4 },
				},
				{
					kind: "fly",
					t0: t0 + 800,
					t1: t0 + 1000,
					from: { x: 56, y: 25, z: 4 },
					to: { x: 58, y: 25, z: 0.4 },
				},
				{
					kind: "fly",
					t0: t0 + 1000,
					t1: t0 + 1200,
					from: { x: 58, y: 25, z: 0.4 },
					to: { pid: GETS },
				},
				{ kind: "hold", t0: t0 + 1200, pid: GETS, style: "hold" },
			] as BallSeg[];
			assert.isEmpty(afterTheBall(tl, level));
		}
	});
});
