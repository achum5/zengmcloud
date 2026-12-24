import { assert, test } from "vitest";
import type { FootStep } from "./footsteps.ts";
import { type HisSteps, stepsApart } from "./stepsApart.ts";

// NO TWO MEN'S SHOES ON THE SAME SPOT (see stepsApart.ts).
const step = (
	foot: 0 | 1,
	t0: number,
	t1: number,
	x: number,
	y: number,
	set?: true,
): FootStep => ({ foot, t0, t1, x, y, yaw: 0, ...(set ? { set } : {}) });
const his = (...steps: FootStep[]): HisSteps => ({
	height: 6.6,
	steps,
	till: Infinity,
});
const done = (...men: HisSteps[]) => {
	const it = stepsApart(men.map((his, who) => ({ who, his })));
	while (!it.next().done) {
		// (All of it.)
	}
};
const off = (a: FootStep, b: FootStep) => Math.hypot(a.x - b.x, a.y - b.y);

test("a foot coming down on another man's goes beside it", () => {
	const there = step(0, 0, 2000, 10, 5);
	const lands = step(1, 500, 900, 10.1, 5.05);
	done(his(there), his(lands));
	assert.deepStrictEqual(there, step(0, 0, 2000, 10, 5));
	assert(off(there, lands) > 0.24);
	assert(off(lands, step(1, 500, 900, 10.1, 5.05)) <= 0.55);
	assert.strictEqual(lands.t0, 500);
	assert.strictEqual(lands.t1, 900);
});

test("a foot with room, or down once the other has left, stays where it was", () => {
	const there = step(0, 0, 2000, 10, 5);
	const beside = step(1, 500, 900, 10, 5.6);
	const later = step(0, 2400, 2800, 10, 5);
	done(his(there), his(beside, later));
	assert.deepStrictEqual(beside, step(1, 500, 900, 10, 5.6));
	assert.deepStrictEqual(later, step(0, 2400, 2800, 10, 5));
});

test("feet set for his shot stay where the shot has them", () => {
	const there = step(0, 0, 2000, 10, 5);
	const shot = step(1, 500, 900, 10.1, 5.05, true);
	done(his(there), his(shot));
	assert.deepStrictEqual(shot, step(1, 500, 900, 10.1, 5.05, true));
});

test("nor does it go onto his own other foot", () => {
	const there = step(0, 0, 2000, 10, 5);
	const own = step(0, 400, 1200, 10.1, 5.45);
	const lands = step(1, 500, 900, 10.1, 5.05);
	done(his(there), his(own, lands));
	assert(off(there, lands) > 0.2);
	assert(off(own, lands) > 0.2);
});
