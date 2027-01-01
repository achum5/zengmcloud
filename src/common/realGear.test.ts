import { assert, describe, test } from "vitest";
import { realGearFor, realGearOf } from "./realGear.ts";
import { realGearSchema } from "./realGearSchema.ts";

const sleeve = { arm: "shoot", length: "full", color: "white" } as const;

describe("realGear", () => {
	test("a file's gear, kept by player and season", () => {
		const parsed = realGearSchema.safeParse({
			players: {
				iversal01: { "2001": { sleeve }, "2011": {} },
				nobody01: {},
			},
		});
		assert.isTrue(parsed.success);
		const gear = parsed.data!;
		assert.deepEqual(gear.players, {
			iversal01: { "2001": { sleeve }, "2011": {} },
		});
		const his = realGearOf(gear, "iversal01");
		assert.isUndefined(realGearFor(his, 2000));
		assert.deepEqual(realGearFor(his, 2001), { sleeve });
		assert.deepEqual(realGearFor(his, 2007), { sleeve });
		// His own gear again.
		assert.isUndefined(realGearFor(his, 2011));
		assert.isUndefined(realGearOf(gear, "jordami01"));
		assert.isUndefined(realGearOf(gear, undefined));
	});

	test("his hand holds whatever the season", () => {
		const gear = realGearSchema.parse({
			players: {
				lefty01: { "1995": {}, "2001": { sleeve, hand: "L" }, "2011": {} },
			},
		});
		const his = realGearOf(gear, "lefty01");
		// Before the first entry, after the last, in an empty one.
		assert.deepEqual(realGearFor(his, 1990), { hand: "L" });
		assert.deepEqual(realGearFor(his, 1997), { hand: "L" });
		assert.deepEqual(realGearFor(his, 2005), { sleeve, hand: "L" });
		assert.deepEqual(realGearFor(his, 2015), { hand: "L" });
		// Said twice, the last says it.
		const twice = realGearSchema.parse({
			players: { a: { "2001": { hand: "R" }, "2005": { hand: "L" } } },
		});
		assert.deepEqual(realGearFor(realGearOf(twice, "a"), 2002), {
			hand: "L",
		});
	});

	test("a mistake in the file is said", () => {
		for (const players of [
			{ a: { "01": {} } },
			{ a: { "2001": "sleeve" } },
			{ a: { "2001": { cape: { color: "black" } } } },
			{ a: { "2001": { sleeve: { arm: "left" } } } },
			{ a: { "2001": { hand: "left" } } },
		]) {
			assert.isFalse(realGearSchema.safeParse({ players }).success);
		}
	});

	test("the makers to pick from", () => {
		const brands = { "brand-a": { name: "A", mark: "https://x.com/a.png" } };
		assert.deepStrictEqual(
			realGearSchema.parse({ players: {}, brands }).brands,
			brands,
		);
		for (const bad of [
			{ "Brand A": brands["brand-a"] },
			{ a: { name: "A", mark: "a.png" } },
			{ a: { name: "", mark: "https://x.com/a.png" } },
		]) {
			assert.isFalse(
				realGearSchema.safeParse({ players: {}, brands: bad }).success,
			);
		}
	});
});
