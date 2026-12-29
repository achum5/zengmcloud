import { assert, describe, test } from "vitest";
import {
	type Drift,
	GOES_FROM,
	GOES_TILL,
	goesAt,
	landsOff,
} from "./goingWay.ts";

const AIR = 450;
const WAYS: Drift[] = [
	[-3.5, 0],
	[0, 3.5],
	[0, -3.5],
	[2.5, 0],
	[-2.4, 2.4],
	[-2.4, -2.4],
];

describe("his weight the way he is going, on a jump shot", () => {
	test("going nowhere it changes nothing", () => {
		assert.isUndefined(goesAt([0, 0], 100, AIR));
		assert.deepEqual(landsOff([0, 0]), [
			[0, 0],
			[0, 0],
		]);
	});

	test("to his right is to his left, the other way round", () => {
		for (let s = -300; s < AIR + 500; s += 50) {
			const l = goesAt([-1, 3], s, AIR)!;
			const r = goesAt([-1, -3], s, AIR)!;
			assert.closeTo(l.lean, r.lean, 1e-9);
			assert.closeTo(l.tilt, -r.tilt, 1e-9);
			for (const k of [0, 1, 2] as const) {
				assert.closeTo(l.legs[0][k], r.legs[1][k], 1e-9);
				assert.closeTo(l.legs[1][k], r.legs[0][k], 1e-9);
			}
		}
	});

	test("his feet are left behind him as he goes up, and come down out ahead", () => {
		const out = ([r, l]: readonly (readonly number[])[]) =>
			(l![2]! - r![2]!) / 2;
		const thighs = ([r, l]: readonly (readonly number[])[]) =>
			(r![0]! + l![0]!) / 2;
		const left: Drift = [0, 3.5];
		assert.isBelow(out(goesAt(left, 60, AIR)!.legs), -0.4);
		assert.isAbove(out(goesAt(left, AIR, AIR)!.legs), 0.4);
		const back: Drift = [-3.5, 0];
		assert.isAbove(thighs(goesAt(back, 60, AIR)!.legs), 8);
		assert.isBelow(thighs(goesAt(back, AIR, AIR)!.legs), -4);
		for (const [on, to] of WAYS) {
			const [r, l] = landsOff([on, to]);
			// (The both of them together, out the way he is going.)
			assert.isAbove((r[0] + l[0]) * on + (r[1] + l[1]) * to, 0);
		}
	});

	test("never in a jerk, from nothing and back to it", () => {
		for (const way of WAYS) {
			let was = [0, 0, 0, 0, 0, 0];
			let by = [0, 0, 0, 0, 0, 0];
			for (let s = -GOES_FROM - 20; s < AIR + GOES_TILL + 20; s += 1000 / 60) {
				const g = goesAt(way, s, AIR);
				const now = g
					? [
							g.lean,
							g.tilt,
							g.legs[0][0],
							g.legs[1][0],
							20 * g.legs[0][2],
							20 * g.legs[1][2],
						]
					: [0, 0, 0, 0, 0, 0];
				const d = now.map((x, i) => x - was[i]!);
				for (const [i, x] of d.entries()) {
					assert.isBelow(Math.abs(x - by[i]!), 4, `${way} at ${s}`);
				}
				was = now;
				by = d;
			}
		}
	});
});
