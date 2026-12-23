import { assert, describe, test } from "vitest";
import { clockOf, goesUp } from "./goesUp.ts";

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

	test("in the air as long as a man that high is", () => {
		for (const kind of ["layup", "floater", "hook"] as const) {
			for (const leap of [0, 0.5, 1]) {
				const g = goesUp(man({ kind, leap }));
				const fall = 2 * Math.sqrt((2 * g.peak) / 32.2) * 1000;
				assert(Math.abs(g.air - fall) < 40, `${kind} ${g.air} ${fall}`);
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
