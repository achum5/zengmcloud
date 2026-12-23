import { assert, test } from "vitest";
import { nightIndex, nightLabel } from "./standingsNight.ts";

const dated = (...dates: string[]) =>
	dates.map((date, i) => ({ day: i + 1, date }));
const nights = dated("2027-10-20", "2027-10-21", "2028-01-06", "2028-01-08");

test("rests on the last night", () => {
	assert.strictEqual(nightIndex(nights, 2028, undefined), 3);
});

test("the same date in another season, or the night before it", () => {
	const picked = { season: 2027, day: 80, date: "2027-01-07" };
	assert.strictEqual(nightIndex(nights, 2028, picked), 2);
	assert.strictEqual(
		nightIndex(nights, 2028, { ...picked, date: "2026-10-21" }),
		1,
	);
	// Past the last night played, or before the first.
	assert.strictEqual(
		nightIndex(nights, 2028, { ...picked, date: "2027-04-10" }),
		3,
	);
	assert.strictEqual(
		nightIndex(nights, 2028, { ...picked, date: "2026-10-01" }),
		0,
	);
});

test("without dates, the same day", () => {
	const days = [{ day: 1 }, { day: 2 }, { day: 5 }];
	assert.strictEqual(nightIndex(days, 2028, { season: 2027, day: 4 }), 1);
	assert.strictEqual(nightLabel(days[2]!), "Day 5");
	assert.strictEqual(nightLabel(nights[2]!), "Jan 6, 2028");
});
