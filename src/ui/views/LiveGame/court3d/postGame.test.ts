import { assert, describe, test } from "vitest";
import type { CourtTimeline, Track } from "./director.ts";
import { evalPlayer, runSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, rimX } from "./geometry.ts";
import { backToTheBasket, roomed } from "./postGame.ts";
import type { RatingKey } from "./ratings.ts";
import { toLeaveLane } from "./rules.ts";
import { compile } from "./testGame.ts";
import type { AnimName } from "./poses.ts";

// BACK TO THE BASKET (see postGame.ts): a man with the ball inside, his man
// on him, turns his back to him and goes to work.

const base = compile("a", 4).tl;
const RIM = { x: rimX(0), y: COURT_H / 2 };
const man = (pid: number, team: 0 | 1, at: Pt): Track => ({
	pid,
	team,
	start: at,
	moves: [],
	acts: [],
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});
const CAUGHT = 2000;
const UP = 5000;
const OUT = 5640;
// Thrown to him 15 feet out, off the side of the lane, he goes up from 6 feet
// three seconds on - his man between him and the rim, going with him.
const touch = (
	anim: AnimName,
	{
		inside = 0.9,
		beats = [] as CourtTimeline["beats"],
		gap = 2.6,
		across = 14,
	} = {},
) => {
	const by = man(1, 0, { x: RIM.x - 11, y: across });
	const up = { x: RIM.x - 5.5, y: 22.5 };
	by.moves = [{ t0: 2600, t1: UP, from: by.start, to: up, anim: "dribble" }];
	const shot = { t0: UP, t1: 6000, anim, look: RIM };
	by.acts = [shot];
	const his = (P: Pt) => {
		const r = Math.hypot(RIM.x - P.x, RIM.y - P.y);
		return {
			x: P.x + ((RIM.x - P.x) * gap) / r,
			y: P.y + ((RIM.y - P.y) * gap) / r,
		};
	};
	const on = man(2, 1, his(by.start));
	on.moves = [{ t0: 2600, t1: UP, from: on.start, to: his(up), anim: "slide" }];
	const passer = man(3, 0, { x: RIM.x - 25, y: 10 });
	const help = man(4, 1, { x: RIM.x - 18, y: 40 });
	const tl: CourtTimeline = {
		...base,
		end: 9000,
		cuts: [],
		beats,
		fx: [],
		tracks: new Map([by, on, passer, help].map((t) => [t.pid, t])),
		ball: [
			{ kind: "hold", t0: 0, pid: 3, style: "hold" },
			{ kind: "fly", t0: 1500, t1: CAUGHT, from: { pid: 3 }, to: { pid: 1 } },
			{ kind: "hold", t0: CAUGHT, pid: 1, style: "hold" },
			{ kind: "hold", t0: 2600, pid: 1, style: "dribble" },
			{ kind: "hold", t0: 4600, pid: 1, style: "hold" },
			{
				kind: "fly",
				t0: OUT,
				t1: 6200,
				from: { pid: 1 },
				to: { x: RIM.x, y: RIM.y, z: 10 },
			},
		],
	};
	const level = (pid: number, _keys: RatingKey[]) =>
		pid === 1 ? inside : 0.35;
	const made = backToTheBasket(tl, level);
	return { tl, by, on, up, shot, made };
};
const off = (P: Pt) => Math.hypot(P.x - RIM.x, P.y - RIM.y);

describe("3D post game", () => {
	test("a man strong inside backs his man down, and goes up from where and when he did", () => {
		for (const anim of ["layup", "hook", "fade", "dunk1"] as AnimName[]) {
			const { tl, by, on, up, shot, made } = touch(anim);
			assert.strictEqual(made.length, 1, anim);
			const p = made[0]!;
			assert.isTrue(by.acts.includes(shot));
			const P = runSpotOf(by, UP);
			assert.isBelow(Math.hypot(P.x - up.x, P.y - up.y), 0.05, anim);
			// (The ball his from the catch till it goes up, bounced as he goes.)
			const his = tl.ball.filter((s) => s.kind === "hold" && s.pid === 1);
			assert.strictEqual(his[0]!.t0, CAUGHT);
			assert.isTrue(
				his.some((s) => s.kind === "hold" && s.style === "dribble"),
			);
			assert.isTrue(tl.ball.some((s) => s.kind === "fly" && s.t0 === OUT));
			// Nearer the rim with each bump, never quicker than a man backs one
			// down; his back to it, his man on him.
			let last = off(runSpotOf(by, p.t0 + 500));
			for (let t = p.t0 + 500; t < p.turns; t += 50) {
				const A = runSpotOf(by, t);
				const r = off(A);
				assert.isAtMost(r, last + 0.1, `${anim} ${t}`);
				last = r;
				const M = runSpotOf(on, t);
				const gap = Math.hypot(M.x - A.x, M.y - A.y);
				assert.isAbove(gap, 1.3, `${anim} ${t}`);
				assert.isBelow(gap, 3, `${anim} ${t}`);
				const yaw = evalPlayer(tl, 1, t).yaw;
				const to = Math.atan2(RIM.y - A.y, RIM.x - A.x);
				assert.isBelow(Math.cos(yaw - to), -0.6, `${anim} ${t}`);
			}
		}
	});

	test("not called for one, he is at it where there is room, likelier passing out of it", () => {
		const room = [16, 22, 10];
		assert.isAbove(roomed(0.4, room, true), 5 * roomed(0.4, room));
		assert.isAbove(roomed(0.4, room, true), 3 * roomed(0.4, [6, 11, 5], true));
		assert.strictEqual(roomed(0, room, true), 0);
	});

	test("never three seconds in the lane with it", () => {
		const inThere = (P: Pt) =>
			toLeaveLane(Math.abs(P.x - (RIM.x > COURT_W / 2 ? COURT_W : 0)), P.y) > 0;
		for (const across of [10, 14, 16, 18, 21]) {
			const { by, made } = touch("hook", { across });
			const p = made[0];
			// (Come to him in the lane, up from in there three seconds on: with
			// no time for it, it is left as it was.)
			if (across > 16) {
				assert.isUndefined(p, `${across}`);
				continue;
			}
			if (!p) {
				continue;
			}
			let t = UP;
			while (t > CAUGHT && inThere(runSpotOf(by, t))) {
				t -= 20;
			}
			assert.isAtMost(UP - t, 2700, `${across}`);
		}
	});

	test("nobody is dragged about: no jump in where the two of them are", () => {
		const { by, on } = touch("layup");
		for (const tr of [by, on]) {
			let P = runSpotOf(tr, CAUGHT - 500);
			for (let t = CAUGHT - 480; t < 9000; t += 20) {
				const Q = runSpotOf(tr, t);
				assert.isBelow(
					Math.hypot(Q.x - P.x, Q.y - P.y) / 0.02,
					16,
					`${tr.pid} ${t}`,
				);
				P = Q;
			}
		}
	});

	test("not a man with no game inside, nor with nobody on him, nor at a whistle", () => {
		assert.lengthOf(touch("layup", { inside: 0 }).made, 0);
		assert.lengthOf(touch("layup", { gap: 8 }).made, 0);
		const whistle = { ...base.beats[0]!, type: "pf", actionStart: 3000 };
		assert.lengthOf(touch("layup", { beats: [whistle] }).made, 0);
	});
});
