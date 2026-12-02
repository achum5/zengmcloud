import { describe, expect, test } from "vitest";
import { ratingChangeClass } from "./ratingChangeClass.ts";

describe("ratingChangeClass", () => {
	test("up, down and unchanged on the same scale", () => {
		expect(ratingChangeClass(58, 55, false, false)).toBe("rating-up");
		expect(ratingChangeClass(52, 55, false, false)).toBe("rating-down");
		expect(ratingChangeClass(55, 55, false, false)).toBeUndefined();
		expect(ratingChangeClass(6, 5, true, true)).toBe("rating-up");
		expect(ratingChangeClass(4, 5, true, true)).toBe("rating-down");
		expect(ratingChangeClass(5, 5, true, true)).toBeUndefined();
	});

	test("an exact draft-year row is read on the coarse rookie row's scale", () => {
		// 57 shows as 5 on the coarse scale, so a 6 is up
		expect(ratingChangeClass(6, 57, true, false)).toBe("rating-up");
		// 61 shows as 6, so a 6 is no change even though 6 < 61
		expect(ratingChangeClass(6, 61, true, false)).toBeUndefined();
		expect(ratingChangeClass(5, 61, true, false)).toBe("rating-down");
	});

	test("nothing to compare against", () => {
		expect(ratingChangeClass(60, undefined, false, false)).toBeUndefined();
		expect(ratingChangeClass(undefined, 60, false, false)).toBeUndefined();
		// An exact number can't be recovered from a coarse one
		expect(ratingChangeClass(64, 6, false, true)).toBeUndefined();
	});
});
