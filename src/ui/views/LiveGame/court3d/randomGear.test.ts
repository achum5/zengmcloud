import { assert, describe, test } from "vitest";
import { cleanPlayerGear } from "../../../../common/playerGear.ts";
import type { RealShoe } from "../../../../common/realShoes.ts";
import { gearFor, kitsFor } from "./figure.ts";
import { gearShare } from "./gearEra.ts";
import { randomGear } from "./randomGear.ts";

const colors = ["#1d3461", "#f28c28", "#c4ced4"] as [string, string, string];
const dress = { colors };
const shoe = (brand: string, name: string): RealShoe => ({
	brand,
	name,
	picture: `https://example.com/${brand}/${name}.png`,
	cut: "low",
	paint: true,
});
const shoes = {
	list: {
		"big/one": shoe("big", "one"),
		"big/two": shoe("big", "two"),
		"small/one": shoe("small", "one"),
		"paid/one": shoe("paid", "one"),
	},
	common: {
		"2020": { "big/one": 60, "big/two": 30, "small/one": 10, "paid/one": 0.01 },
	},
};
const about = { pid: 7, dress, colors, season: 2027, age: 26, shoes };
const ROLLS = Array.from({ length: 3000 }, (_, i) => i * 7919);

describe("randomGear", () => {
	test("each piece on about as many as really wore it, none before its time", () => {
		const all = ROLLS.map((roll) => randomGear(roll, about));
		const share = (on: (gear: (typeof all)[number]) => unknown) =>
			all.filter(on).length / all.length;
		assert.closeTo(
			share((g) => g.sleeve),
			gearShare("sleeve", 2027),
			0.04,
		);
		assert.closeTo(
			share((g) => g.tights),
			gearShare("tights", 2027),
			0.04,
		);
		assert.closeTo(
			share((g) => g.wrist),
			gearShare("wrist", 2027),
			0.05,
		);
		assert.isBelow(
			share((g) => g.goggles || g.mask),
			0.001,
		);

		for (const roll of ROLLS.slice(0, 300)) {
			const old = randomGear(roll, { ...about, season: 1985 });
			assert.isUndefined(old.sleeve);
			assert.isUndefined(old.tights);
			assert.isUndefined(old.calf);
			assert.isUndefined(old.shoe!.art);
		}
	});

	test("shoes as the league wore them, or of his own maker", () => {
		const of = (brand: string, maker?: string) =>
			ROLLS.filter((roll) =>
				randomGear(roll, { ...about, maker }).shoe!.art!.includes(`/${brand}/`),
			).length / ROLLS.length;
		assert.closeTo(of("big"), 0.9, 0.03);
		assert.isBelow(of("paid"), 0.005);
		assert.strictEqual(of("paid", "paid"), 1);
	});

	test("kept as it is picked, and worn as it is", () => {
		const home = kitsFor(dress, dress)[1];
		for (const roll of ROLLS.slice(0, 500)) {
			const gear = randomGear(roll, { ...about, hand: "L" });
			assert.deepStrictEqual(cleanPlayerGear(gear), gear);
			assert.strictEqual(gear.hand, "L");
			const worn = gearFor(7, home, { colors, picks: gear, season: 2027 });
			assert.strictEqual(!!worn.sleeve, !!gear.sleeve);
			assert.strictEqual(worn.tights?.legs, gear.tights?.legs);
			assert.strictEqual(!!worn.tee, !!gear.tee);
			assert.strictEqual(worn.cut, "low");
		}
	});
});
