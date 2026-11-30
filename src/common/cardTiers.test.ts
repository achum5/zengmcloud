import { assert, describe, test } from "vitest";
import { CARD_TIERS, tierForRank, tierShown } from "./cardTiers.ts";

describe("tierForRank", () => {
	test("one 1/1 per season, then the shares, then base", () => {
		const total = 400;
		const counts = new Map<string, number>();
		for (let rank = 1; rank <= total; rank++) {
			const id = tierForRank(rank, total).id;
			counts.set(id, (counts.get(id) ?? 0) + 1);
		}
		assert.strictEqual(counts.get("black"), 1);
		assert.strictEqual(counts.get("gold"), 4);
		assert.strictEqual(counts.get("orange"), 8);
		assert.strictEqual(counts.get("green"), 20);
		assert.strictEqual(counts.get("blue"), 40);
		assert.strictEqual(counts.get("silver"), 80);
		assert.strictEqual(counts.get("base"), 247);
	});

	test("an unranked season gets the base card", () => {
		assert.strictEqual(tierForRank(Infinity, 400).id, "base");
	});

	test("rarer versions come first", () => {
		assert.deepStrictEqual(
			CARD_TIERS.map((tier) => tier.id),
			["black", "gold", "orange", "green", "blue", "silver", "base"],
		);
	});
});

describe("tierShown", () => {
	test("a serial within the print run, the same every time", () => {
		for (const tier of CARD_TIERS) {
			const shown = tierShown(tier, 123, 2016);
			if (tier.of === undefined) {
				assert.strictEqual(shown.serial, undefined);
			} else {
				assert.isAtLeast(shown.serial!, 1);
				assert.isAtMost(shown.serial!, tier.of);
				assert.strictEqual(tierShown(tier, 123, 2016).serial, shown.serial);
			}
		}
	});

	test("the 1/1 stamps in silver foil", () => {
		const black = tierShown(CARD_TIERS[0]!, 1, 2000);
		assert.strictEqual(black.color, "#121212");
		assert.notStrictEqual(black.foil, black.color);
	});
});
