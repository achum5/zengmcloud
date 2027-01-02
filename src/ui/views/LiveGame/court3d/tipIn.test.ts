import { assert, describe, test } from "vitest";
import { COURT_H, rimX } from "./geometry.ts";
import { GRAVITY, SAMPLE_MS, type ShotPlay } from "./physics.ts";
import {
	clearOfIt,
	TIP_OUT,
	tipLeap,
	tipReach,
	tipsAt,
	tipsFrom,
	tipsOff,
} from "./tipIn.ts";

const X = rimX(0);
const IN = X > 47 ? -1 : 1;
// (Off the front of the iron, up and out a little.)
const OFF = {
	t: 300,
	p: { x: X + IN * 1.4, y: COURT_H / 2, z: 10.6 },
	v: { x: IN * 2, y: 0, z: 4 },
	w: { x: 0, y: 0, z: 0 },
};

describe("a miss tipped back up", () => {
	test("is anybody's as soon as it is off the iron, on the way it is going", () => {
		const s = 0.3;
		const play = {
			made: false,
			last: 100,
			end: {
				...OFF,
				t: 400,
				p: {
					x: OFF.p.x + OFF.v.x * s,
					y: OFF.p.y,
					z: OFF.p.z + OFF.v.z * s - 0.5 * GRAVITY * s * s,
				},
				v: { ...OFF.v, z: OFF.v.z - GRAVITY * s },
			},
		} as unknown as ShotPlay;
		const e = clearOfIt(play);
		assert(e.t > 100 && e.t <= 100 + 15 + SAMPLE_MS);
		// (Flown on from there, it is where it was.)
		const on = (400 - e.t) / 1000;
		assert.closeTo(e.p.x + e.v.x * on, play.end.p.x, 1e-9);
		assert.closeTo(
			e.p.z + e.v.z * on - 0.5 * GRAVITY * on * on,
			play.end.p.z,
			1e-9,
		);
		assert.strictEqual(clearOfIt({ ...play, made: true }).t, 400);
	});

	test("is met up in the air, never in the cylinder nor behind the glass", () => {
		const reach = tipReach(82);
		const leap = tipLeap(7, 1000, 0.6);
		const at = tipsOff(0, OFF, reach, leap);
		assert(at);
		assert.strictEqual(at.late, 0);
		const up = at.p.z - reach;
		assert(up >= 0.3 && up <= leap, `${up}`);
		// (Over the rim, on its way into it: not his to touch.)
		const mid = { x: X, y: COURT_H / 2, z: 10.8 };
		assert.strictEqual(tipsAt(0, mid, -2, reach, 3), undefined);
		const behind = { x: X - IN * 2, y: COURT_H / 2, z: 10 };
		assert.strictEqual(tipsAt(0, behind, -2, reach, 3), undefined);
	});

	test("finds him an arm's length outside it, the rim past it", () => {
		const p = { x: X + IN * 1.5, y: COURT_H / 2 + 1 };
		const from = tipsFrom(0, p);
		const far = (q: { x: number; y: number }) =>
			Math.hypot(q.x - X, q.y - COURT_H / 2);
		assert.closeTo(far(from) - far(p), TIP_OUT, 1e-9);
	});

	test("is too high for a small man who hardly jumps", () => {
		const high = { ...OFF, p: { ...OFF.p, z: 11.4 }, v: { x: 0, y: 0, z: 0 } };
		const small = tipReach(72);
		const at = tipsOff(0, high, small, 1);
		assert(at === undefined || at.p.z - small <= 1);
		assert(tipReach(84) > small + 1);
	});
});
