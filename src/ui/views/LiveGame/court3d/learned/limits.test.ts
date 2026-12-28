import { assert, test } from "vitest";
import { limitsOf, placeOnWay, wayAt, waySoonest } from "./limits.ts";

const SLOW_BIG = limitsOf(70, 25, 15);
const WING = limitsOf(50, 50, 50);
const QUICK_GUARD = limitsOf(33, 85, 80);
const TIMES = [0.4, 1, 1.5, 2, 2.8, 4];

test("a slow big man goes from nearer by than a wing, and a wing than a quick guard", () => {
	for (const left of TIMES) {
		assert(wayAt(SLOW_BIG, left, 0) < wayAt(WING, left, 0));
		assert(wayAt(WING, left, 0) < wayAt(QUICK_GUARD, left, 0));
	}
});

test("now and then a slow big man goes from as far as a quick guard mostly does", () => {
	assert(wayAt(SLOW_BIG, 2, 2.2) > wayAt(QUICK_GUARD, 2, -0.7));
});

test("his place and how far off he is say the same, whoever he is", () => {
	for (const hgt of [0, 30, 60, 100]) {
		for (const spd of [0, 50, 100]) {
			const who = limitsOf(hgt, spd, 100 - hgt);
			for (const left of TIMES) {
				let last = -1;
				for (const z of [-1.5, -0.5, 0, 0.8, 1.8]) {
					const ft = wayAt(who, left, z);
					assert(ft > last);
					assert(ft < 60);
					last = ft;
					if (ft > 0) {
						assert.closeTo(placeOnWay(who, left, ft), z, 1e-6);
					}
				}
			}
		}
	}
});

test("quick is his speed for his size", () => {
	assert.closeTo(WING.quick, 0, 1e-9);
	assert(QUICK_GUARD.quick > 1 && SLOW_BIG.quick < -1);
	assert(limitsOf(70, 70, 50).quick > limitsOf(70, 30, 50).quick);
	assert.deepEqual(limitsOf(61, 47, 33), limitsOf(61, 47, 33));
});

test("a slow big man far out has to go sooner than a quick guard", () => {
	for (const ft of [10, 16, 22]) {
		assert(waySoonest(SLOW_BIG, ft) > waySoonest(QUICK_GUARD, ft));
	}
	for (const who of [SLOW_BIG, WING, QUICK_GUARD]) {
		let last = 0;
		for (let ft = 0; ft < 45; ft++) {
			const left = waySoonest(who, ft);
			assert(left >= last && left <= 4);
			last = left;
		}
	}
});

test("a big man turns and brakes less sharply than a guard", () => {
	assert(SLOW_BIG.turn < WING.turn && WING.turn < QUICK_GUARD.turn);
	for (const hgt of [0, 50, 100]) {
		for (const spd of [0, 50, 100]) {
			const { turn } = limitsOf(hgt, spd, 50);
			assert(turn >= 0.6 && turn <= 1.05);
		}
	}
});
