import { assert, describe, test } from "vitest";
import {
	BASKET_RIM,
	flightOf,
	onFloor,
	project,
	shotFeet,
	shotPoint,
	VIEW,
} from "./shotView.ts";

// The same spot at each end of the court the shots are kept on: 20 ft out
// from the baseline, 8 ft off the sideline to the shooter's left.
const visitors = { side: 0, x: 20, y: 42 } as const;
const home = { side: 1, x: 74, y: 8 } as const;

describe("shot chart view", () => {
	test("both teams' shots are on the same half court", () => {
		assert.deepStrictEqual(onFloor(visitors), { across: 8, depth: 20 });
		assert.deepStrictEqual(onFloor(home), onFloor(visitors));
		assert.deepStrictEqual(shotPoint(home), shotPoint(visitors));
		assert.strictEqual(shotFeet(home), 23);
	});

	test("a heave from past half court stays on the chart", () => {
		const heave = { side: 0, x: 58, y: 25 } as const;
		const [x, y] = shotPoint(heave);
		assert(x > VIEW.x && x < VIEW.x + VIEW.w);
		assert(y > VIEW.y && y < VIEW.y + VIEW.h);
		assert.strictEqual(shotFeet(heave), 53);
	});

	test("the basket is clear of the floor", () => {
		assert(BASKET_RIM[1] < project(25, 0)[1]);
	});

	test("a shot's flight goes from its spot to the rim", () => {
		const flight = flightOf(visitors);
		const from = shotPoint(visitors);
		const last = flight.at(-1)!;
		for (const k of [0, 1] as const) {
			assert.closeTo(flight[0]![k], from[k], 1e-9);
			assert.closeTo(last[k], BASKET_RIM[k], 1e-9);
		}
	});
});
