import { assert, describe, test } from "vitest";
import { clockOf, goesUp, offBoth } from "./goesUp.ts";

type Up = Parameters<typeof goesUp>[0];
const man = (over: Partial<Up> = {}): Up => ({
	kind: "layup",
	two: false,
	clutch: false,
	pace: 9,
	inches: 79,
	leap: 0.5,
	met: 0,
	draw: [0.5, 0.5, 0.5],
	...over,
});

describe("how a man goes up at the rim", () => {
	test("up longer at a run, off better legs and for a shorter man", () => {
		assert(goesUp(man({ pace: 16 })).air > goesUp(man({ pace: 3 })).air);
		assert(goesUp(man({ leap: 1 })).peak > goesUp(man({ leap: 0 })).peak);
		assert(goesUp(man({ inches: 73 })).peak > goesUp(man({ inches: 84 })).peak);
	});

	test("met up there, he lets it go sooner or hangs with it", () => {
		const free = goesUp(man()).gone;
		assert(goesUp(man({ met: 1, draw: [0.5, 0.1, 0.5] })).gone < free);
		assert(goesUp(man({ met: 1, draw: [0.5, 0.9, 0.5] })).gone > free);
	});

	test("two of his own strides with it on the run, one gather off both feet or stood", () => {
		for (const kind of ["layup", "floater", "hook"] as const) {
			// (Last bounce to off the floor, NBA: 0.84 s at 15 ft/s and over, 1.1
			// at 5 to 10 - a quarter of a second of it the ball's way up to him.)
			assert.closeTo(goesUp(man({ kind, pace: 17 })).loads, 700, 60);
			assert.closeTo(goesUp(man({ kind, pace: 7.5 })).loads, 820, 70);
			assert.isBelow(goesUp(man({ kind, pace: 1 })).loads, 420);
		}
		assert.isBelow(goesUp(man({ pace: 12, two: true })).loads, 450);
		assert.isBelow(
			goesUp(man({ pace: 12, kind: "hook", two: true })).loads,
			450,
		);
	});

	test("in the air as long as a man that high is", () => {
		for (const kind of ["layup", "floater", "hook"] as const) {
			for (const leap of [0, 0.5, 1]) {
				const g = goesUp(man({ kind, leap }));
				const fall = 2 * Math.sqrt((2 * g.peak) / 32.2) * 1000;
				assert(Math.abs(g.air - fall) < 40, `${kind} ${g.air} ${fall}`);
			}
		}
	});

	test("a layup: up as long as NBA men are, the middle one and either side of it", () => {
		// (Off film: 0.33 to 0.71 s, 0.57 the middle one.)
		const airs: number[] = [];
		for (const pace of [3, 9, 15]) {
			for (const met of [0, 0.5, 1]) {
				for (const inches of [74, 79, 83]) {
					for (const leap of [0.2, 0.45, 0.8]) {
						for (const a of [0.1, 0.3, 0.5, 0.7, 0.9]) {
							airs.push(
								goesUp(man({ pace, met, inches, leap, draw: [a, 0.5, 0.5] }))
									.air,
							);
						}
					}
				}
			}
		}
		airs.sort((x, y) => x - y);
		const at = (q: number) => airs[Math.floor(q * (airs.length - 1))]!;
		assert.closeTo(at(0.5), 570, 40);
		assert.isAbove(at(0.02), 330);
		assert.isBelow(at(0.98), 760);
	});

	test("a floater: hardly a jump, gone soon after he leaves the floor", () => {
		const f = goesUp(
			man({ kind: "floater", pace: 9, met: 0.5, draw: [0.5, 0.5, 0.5] }),
		);
		// (Off film, off the one foot: 0.25 to 0.6 s, 0.42 the middle one - ours in
		// games, shorter men and quicker in to it than this one.)
		assert.closeTo(f.air, 400, 50);
		assert.isBelow(f.gone * f.air, 250);
		assert.isAbove(f.loads, 300);
	});

	test("a hook: off the one foot hardly a jump, off both a real one", () => {
		// (Off film: 0.1 to 0.35 s off the one, 0.37 to 0.6 off both, gone 0.1 to
		// 0.27 s after his feet are off it.)
		const one = goesUp(man({ kind: "hook", pace: 9, met: 0.5 }));
		const both = goesUp(man({ kind: "hook", pace: 3, met: 0.5, two: true }));
		assert.isBelow(one.air, 430);
		assert.closeTo(both.air, 530, 60);
		assert.closeTo(both.gone * both.air, 190, 70);
	});

	test("a floater or a hook goes up off both feet when he has all but stopped, off the one on the run", () => {
		for (const kind of ["floater", "hook"] as const) {
			assert(offBoth(kind, 2, 0));
			assert(!offBoth(kind, 15, 0.99));
			let was = 1;
			for (const pace of [2, 5, 8, 11, 14]) {
				const share =
					Array.from({ length: 100 }, (_, i) =>
						offBoth(kind, pace, i / 100),
					).filter(Boolean).length / 100;
				assert(share <= was);
				was = share;
			}
		}
	});

	test("his move keeps its order, whatever its time", () => {
		for (const kind of ["layup", "floater", "hook"] as const) {
			for (const met of [0, 1]) {
				for (const d of [0.05, 0.5, 0.95]) {
					const keys = clockOf(
						kind,
						goesUp(man({ kind, met, draw: [d, d, d] })),
					);
					for (let i = 1; i < keys.length; i++) {
						assert(keys[i]![0] > keys[i - 1]![0]);
						assert(keys[i]![1] > keys[i - 1]![1]);
					}
				}
			}
		}
	});
});
