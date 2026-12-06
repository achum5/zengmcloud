import { assert, test } from "vitest";
import {
	PRO_RATINGS_COLOR,
	ratingsColorThresholds,
} from "./ratingsColorScale.ts";

test("pro rows and ratings without a college line keep the pro scale", () => {
	assert.strictEqual(ratingsColorThresholds("pro", "ovr"), PRO_RATINGS_COLOR);
	assert.strictEqual(
		ratingsColorThresholds(undefined, "ovr"),
		PRO_RATINGS_COLOR,
	);
	assert.strictEqual(
		ratingsColorThresholds("college", undefined),
		PRO_RATINGS_COLOR,
	);
	assert.strictEqual(
		ratingsColorThresholds("college", "glk"),
		PRO_RATINGS_COLOR,
	);
});

test("college rows are coloured on a lower, ordered scale", () => {
	const ovr = ratingsColorThresholds("college", "ovr");
	assert.isBelow(ovr[2], PRO_RATINGS_COLOR[2]);
	for (const key of ["ovr", "pot", "spd", "tp", "reb"]) {
		const t = ratingsColorThresholds("college", key);
		assert.isBelow(t[0], t[1]);
		assert.isBelow(t[1], t[2]);
		assert.isBelow(t[2], t[3]);
	}
});
