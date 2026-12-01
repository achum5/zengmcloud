import { assert, describe, test } from "vitest";
import { realGearFor, realGearOf, realGearSchema } from "./realGear.ts";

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

	test("a mistake in the file is said", () => {
		for (const players of [
			{ a: { "01": {} } },
			{ a: { "2001": "sleeve" } },
			{ a: { "2001": { cape: { color: "black" } } } },
			{ a: { "2001": { sleeve: { arm: "left" } } } },
		]) {
			assert.isFalse(realGearSchema.safeParse({ players }).success);
		}
	});
});
