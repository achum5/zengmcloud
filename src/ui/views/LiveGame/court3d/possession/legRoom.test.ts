import { assert, test } from "vitest";
import type { Pt } from "../geometry.ts";
import { footPlanner, type FootStep, type StepIn } from "./footsteps.ts";
import {
	goesX,
	goesY,
	LEG_KEPT,
	legInto,
	legsIn,
	nearestRoom,
	OWN_ROUND,
	packGoes,
	roundOwn,
} from "./legRoom.ts";

const TALL = 6.6;
// A man stood with his hips over (x, y), facing along x, his feet `wide` apart.
const stoodAt = (x: number, y: number, wide = 1.1): Float64Array => {
	const out = new Float64Array(2 * LEG_KEPT);
	for (const f of [0, 1] as const) {
		const side = f === 0 ? 1 : -1;
		legInto(
			out,
			f * LEG_KEPT,
			TALL,
			x,
			y,
			0,
			1,
			side,
			x,
			y + (side * wide) / 2,
			0,
			1,
			0,
		);
	}
	return out;
};
const most = (a: Float64Array, b: Float64Array): number =>
	Math.max(
		...[0, 1].flatMap((i) =>
			[0, 1].map((j) => legsIn(a, i * LEG_KEPT, b, j * LEG_KEPT, 0)),
		),
	);

test("legs in the same spot are in each other, legs well apart are not", () => {
	assert(most(stoodAt(0, 0), stoodAt(0.1, 0.1)) > 0.2);
	assert.strictEqual(most(stoodAt(0, 0), stoodAt(0, 3)), 0);
});

test("a leg is as long as it is, its knee over its toes", () => {
	const a = stoodAt(0, 0);
	const long = (i: number, j: number) =>
		Math.hypot(a[i]! - a[j]!, a[i + 1]! - a[j + 1]!, a[i + 2]! - a[j + 2]!);
	assert.approximately(long(0, 3), 0.246 * TALL, 1e-6);
	assert.approximately(long(3, 6), 0.2355 * TALL, 1e-6);
	assert(a[3]! > a[0]!);
});

test("how far a step goes round is kept to a 128th of a foot", () => {
	for (const [x, y] of [
		[0, 0],
		[-0.99, 0.99],
		[0.4, -0.73],
	] as const) {
		const r = packGoes(x, y);
		assert(Number.isInteger(r));
		assert.approximately(goesX(r), x, 1 / 256);
		assert.approximately(goesY(r), y, 1 / 256);
	}
});

test("looks for the nearest spot with room, and stays where there is none", () => {
	const at = nearestRoom((x, y) => (x > 0.4 ? 0 : 5) + x * x + y * y, 5);
	assert(at.x > 0.4 && at.x < 0.7 && Math.abs(at.y) < 0.12);
	assert.deepEqual(
		nearestRoom(() => Infinity, 5),
		{ x: 0, y: 0 },
	);
});

// He walks by a man stood wide at (x, 0), close enough to step on his foot.
const WIDE = 2.2;
const at = (t: number): Pt => ({ x: (t / 1000) * 4 - 8, y: 1.3 });
const walkBy = (beside?: StepIn["beside"]) => {
	const plan = footPlanner({
		from: 0,
		to: 4000,
		at,
		yaw: () => 0,
		stance: () => false,
		cadence: () => 2.2,
		height: TALL,
		beside,
	});
	plan.through(4000);
	return plan.feet;
};
const besideOne =
	(x: number): StepIn["beside"] =>
	(_t, px, py, out) => {
		if (Math.hypot(px - x, py) > 3.6) {
			return 0;
		}
		out.set(stoodAt(x, 0, WIDE));
		return 2;
	};
// (How far his legs are in the other man's, at most, on each foot down.)
const inOn = (feet: [FootStep[], FootStep[]], x: number) => {
	const other = stoodAt(x, 0, WIDE);
	let deep = 0;
	const leg = new Float64Array(LEG_KEPT);
	for (const f of [0, 1] as const) {
		const side = f === 0 ? 1 : -1;
		for (const s of feet[f]) {
			for (let t = s.t0; t <= Math.min(4000, s.t1); t += 50) {
				const c = at(t);
				legInto(leg, 0, TALL, c.x, c.y, 0, 1, side, s.x, s.y, 0, 1, 0);
				for (const j of [0, LEG_KEPT]) {
					deep = Math.max(deep, legsIn(leg, 0, other, j, 0));
				}
			}
		}
	}
	return deep;
};

test("puts his feet down beside the next man's legs, not in them", () => {
	const as = walkBy();
	let before = 0;
	let after = 0;
	for (let x = -2; x < 2; x += 0.25) {
		const by = walkBy(besideOne(x));
		before += inOn(as, x) > 0.15 ? 1 : 0;
		after += inOn(by, x) > 0.15 ? 1 : 0;
		// (Only where, and only so far: when he steps is his own, and so is
		// every step nowhere near.)
		for (const f of [0, 1] as const) {
			as[f].forEach((s, i) => {
				const n = by[f][i]!;
				assert.approximately(n.t0, s.t0, 60);
				assert(Math.hypot(n.x - s.x, n.y - s.y) < 1.2);
				if (s.x < -6.5) {
					assert.deepEqual([n.x, n.y], [s.x, s.y]);
				}
			});
		}
	}
	assert(before >= 6, `${before}`);
	assert(after <= before / 3, `${after} of ${before}`);
});

test("a foot going by the one he is on goes round its own side of it", () => {
	// Facing along x, the other foot down at (2, 0), landing either side of the
	// line through it: his right foot always out to his right, his left to his
	// left.
	for (const y of [-0.2, -0.05, 0, 0.05, 0.2]) {
		for (const foot of [0, 1] as const) {
			roundOwn(0, y, 4, y, 0, 2, 0, foot);
			const by = (y + OWN_ROUND.y) * (foot === 0 ? 1 : -1);
			assert(by > 0.2, `${foot} at ${y}: ${by}`);
		}
	}
});
