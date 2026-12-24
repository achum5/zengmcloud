import { assert, test } from "vitest";
import type { Pt } from "../geometry.ts";
import { braked, CHASE_ACC, CHASE_W, shortOfLine } from "./inGame.ts";

// After a shot, each man goes after where the director has him (see
// floor/inGame.ts spliceFloor's chasers): pushed onto it, no harder than a
// man can - and, coming at it fast, pulled up in time (THE BRAKES).
const STEP = 0.05;
const chase = (path: Pt[], p0: Pt, v0: Pt, brakes: boolean) => {
	let p = p0;
	let v = v0;
	const kp = CHASE_W * CHASE_W;
	const kd = 2 * CHASE_W;
	const out: { p: Pt; v: Pt }[] = [];
	for (let j = 0; j + 1 < path.length; j++) {
		const g = path[j]!;
		const gf = path[j + 1]!;
		const gv = { x: (gf.x - g.x) / STEP, y: (gf.y - g.y) / STEP };
		let a = {
			x: kp * (g.x - p.x) + kd * (gv.x - v.x),
			y: kp * (g.y - p.y) + kd * (gv.y - v.y),
		};
		if (brakes) {
			a = braked(path, j, p, v, a, STEP);
		}
		const al = Math.hypot(a.x, a.y);
		if (al > CHASE_ACC) {
			a = { x: (a.x * CHASE_ACC) / al, y: (a.y * CHASE_ACC) / al };
		}
		v = { x: v.x + a.x * STEP, y: v.y + a.y * STEP };
		const vl = Math.hypot(v.x, v.y);
		if (vl > 20) {
			v = { x: (v.x * 20) / vl, y: (v.y * 20) / vl };
		}
		p = { x: p.x + v.x * STEP, y: p.y + v.y * STEP };
		out.push({ p, v });
	}
	return out;
};

test("a man run after his spot at full tilt pulls up on it, not on past it and back", () => {
	// (As the blocked dunk at real_55 1759.7 s had it: the director has him
	// in at 13 ft/s, stopped dead 6 ft in front of the rim; he is right on
	// it, but going 17.5 ft/s, caught up from a long way back.)
	const path: Pt[] = [];
	for (let i = 0; i < 120; i++) {
		const t = i * STEP;
		path.push({ x: 6 + Math.max(0, 0.55 - t) * 13, y: 24 });
	}
	const p0 = { x: path[0]!.x + 0.3, y: 24 };
	const v0 = { x: -17.5, y: 0 };
	const past = (run: { p: Pt }[]) => Math.max(...run.map((s) => 6 - s.p.x));
	// (Without the brakes he ran 4 ft on past it: under the basket.)
	assert.isAbove(past(chase(path, p0, v0, false)), 3);
	assert.isBelow(past(chase(path, p0, v0, true)), 1);
});

test("the brakes do not hold back a man a long way off it", () => {
	// (The director has him running away up the floor at 18 ft/s; he is 30
	// ft behind - he goes flat out after it.)
	const path: Pt[] = [];
	for (let i = 0; i < 100; i++) {
		path.push({ x: 30 + i * STEP * 18, y: 25 });
	}
	const run = chase(path, { x: 0, y: 25 }, { x: 10, y: 0 }, true);
	assert.isAtLeast(Math.max(...run.map((s) => Math.hypot(s.v.x, s.v.y))), 19.9);
});

test("at a line he pulls up inside it, and over it he is straight back in", () => {
	// (Going at the end line at 15 ft/s from 8 ft; then 3 ft over it, still
	// going out.)
	const path = Array.from({ length: 200 }, () => ({ x: 4, y: 20 }));
	const run = (p0: Pt, v0: Pt) => {
		let p = p0;
		let v = v0;
		const out: Pt[] = [];
		for (let j = 0; j < 60; j++) {
			const a = shortOfLine(path, j, p, v, { x: 0, y: 0 });
			v = { x: v.x + a.x * STEP, y: v.y + a.y * STEP };
			p = { x: p.x + v.x * STEP, y: p.y + v.y * STEP };
			out.push(p);
		}
		return out;
	};
	assert.isAbove(
		Math.min(...run({ x: 8, y: 20 }, { x: -15, y: 0 }).map((p) => p.x)),
		0,
	);
	const over = run({ x: -3, y: 20 }, { x: -6, y: 4 });
	assert.isAbove(over[Math.round(1.4 / STEP)]!.x, 0);
	// (Not one going out there: he is to throw it in.)
	const out = path.map(() => ({ x: -3, y: 20 }));
	assert.deepEqual(
		shortOfLine(out, 0, { x: -3, y: 20 }, { x: 0, y: 0 }, { x: 0, y: 0 }),
		{ x: 0, y: 0 },
	);
});
