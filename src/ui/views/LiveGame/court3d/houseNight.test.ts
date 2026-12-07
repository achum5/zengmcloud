import { assert, describe, test } from "vitest";
import { houseEnergy, houseFill, riseShare } from "./houseNight.ts";

describe("the home crowd by its team's hype", () => {
	test("without a hype kept, as full as the gate says, as it always was", () => {
		assert.strictEqual(houseFill({ att: 18000, capacity: 18000 }), 0.97);
		assert.closeTo(houseFill({ att: 9000, capacity: 18000 }), 0.5, 1e-9);
		assert.strictEqual(houseFill(undefined), 0.93);
		assert.strictEqual(houseFill({ att: 0, capacity: 18000, hype: 1 }), 0);
		assert.isUndefined(houseEnergy({ att: 18000, capacity: 18000 }));
		assert.strictEqual(riseShare(true), 0.88);
		assert.strictEqual(riseShare(false), 0.45);
	});

	test("a sellout packed for a hyped team, half empty for a dead one", () => {
		const sold = (hype: number, playoffs = false) =>
			houseFill({ att: 18000, capacity: 18000, hype, playoffs });
		assert.strictEqual(sold(1), 0.97);
		assert.closeTo(sold(0), 0.47, 1e-9);
		assert.closeTo(sold(0.5), 0.845, 1e-9);
		for (let h = 0; h < 1; h += 0.05) {
			assert.isAbove(sold(h + 0.05), sold(h));
		}
		// A playoff game packed whatever the season was.
		assert.isAtLeast(sold(0, true), 0.87);
		// Never fuller than the gate.
		assert.closeTo(
			houseFill({ att: 9000, capacity: 18000, hype: 1 }),
			0.5,
			1e-9,
		);
	});

	test("more of them up on their feet the more hyped they are", () => {
		const e0 = houseEnergy({ hype: 0 })!;
		const e1 = houseEnergy({ hype: 1 })!;
		assert.isBelow(riseShare(true, e0), 0.6);
		assert.isAbove(riseShare(true, e1), 0.9);
		assert.isBelow(riseShare(false, e0), riseShare(false, e1));
		// A playoff crowd never dead.
		assert.isAtLeast(houseEnergy({ hype: 0, playoffs: true })!, 0.6);
	});
});

describe("a neutral floor's crowd", () => {
	test("is as many as came, however loud", () => {
		const night = {
			att: 9000,
			capacity: 18000,
			hype: 0.1,
			sold: true as const,
		};
		assert.closeTo(houseFill(night), 0.5, 1e-9);
		assert.closeTo(houseEnergy(night)!, 0.1, 1e-9);
	});
});
