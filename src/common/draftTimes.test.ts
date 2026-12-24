import { assert, test } from "vitest";
import {
	draftClockOpens,
	draftClockOut,
	draftClockRan,
	isDraftHours,
	isDraftPickTime,
	isDraftTime,
	lotteryOver,
	nextTimeOfDay,
	parseDraftHours,
	parseDraftTime,
	pickTimeOf,
	pickTimeText,
	timeOfDayIn,
} from "./draftTimes.ts";

const at = (time: string) => Date.parse(time);
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const NY = "America/New_York";

test("a time of day is on its maker's clock, or on auto play's", () => {
	assert.deepEqual(parseDraftTime(`20:30 Europe/Paris`, NY), {
		minutes: 1230,
		timeZone: "Europe/Paris",
	});
	assert.deepEqual(parseDraftTime("20:30", NY), {
		minutes: 1230,
		timeZone: NY,
	});
	for (const bad of ["24:00", "8:00", "20:00 Nowhere/At_All", "", 5, null]) {
		assert(!isDraftTime(bad), `${bad}`);
	}
	assert(isDraftHours(""));
	assert(isDraftHours(`08:00-23:00 ${NY}`));
	for (const bad of ["08:00", "08:00-24:00", "08:00-23:00 X", undefined]) {
		assert(!isDraftHours(bad), `${bad}`);
	}
});

test("the next time it's that time of day, the clocks changing or not", () => {
	const evening = { minutes: 20 * 60, timeZone: NY };
	const next = (from: string) =>
		new Date(nextTimeOfDay(at(from), evening)).toISOString();
	assert.equal(next("2026-12-26T00:59:00Z"), "2026-12-26T01:00:00.000Z");
	assert.equal(next("2026-12-26T01:00:00Z"), "2026-12-26T01:00:00.000Z");
	assert.equal(next("2026-12-26T01:01:00Z"), "2026-12-27T01:00:00.000Z");
	// (An hour ahead from the 8th of March on.)
	assert.equal(next("2026-03-07T12:00:00Z"), "2026-03-08T01:00:00.000Z");
	assert.equal(next("2026-03-08T02:00:00Z"), "2026-03-09T00:00:00.000Z");
	assert.equal(next("2026-11-01T02:00:00Z"), "2026-11-02T01:00:00.000Z");
});

test("a pick's clock runs in its hours only", () => {
	const hours = parseDraftHours(`20:00-23:00 ${NY}`, NY);
	const six = at("2026-12-25T23:00:00Z");
	assert.equal(draftClockOut(six, 5 * MINUTE, undefined), six + 5 * MINUTE);
	assert.equal(draftClockOpens(six, undefined), undefined);
	assert.equal(draftClockOpens(six, hours), six + 2 * HOUR);
	assert.equal(draftClockOpens(six + 3 * HOUR, hours), undefined);
	assert.equal(
		draftClockOut(six, 5 * MINUTE, hours),
		six + 2 * HOUR + 5 * MINUTE,
	);
	// (The last minute of one evening, and the first four of the next.)
	assert.equal(
		draftClockOut(six + 5 * HOUR - MINUTE, 5 * MINUTE, hours),
		six + 26 * HOUR + 4 * MINUTE,
	);
	assert.equal(draftClockRan(six, six + 48 * HOUR, hours), 6 * HOUR);
	assert.equal(draftClockRan(six, six + HOUR, hours), 0);

	const night = parseDraftHours(`22:00-02:00 ${NY}`, NY);
	assert.equal(draftClockOpens(six + 7 * HOUR, night), undefined);
	assert.equal(draftClockOpens(six + 9 * HOUR, night), six + 28 * HOUR);
	assert.equal(draftClockRan(six, six + 24 * HOUR, night), 4 * HOUR);
	const always = parseDraftHours("08:00-08:00", NY);
	assert.equal(draftClockOut(six, HOUR, always), six + HOUR);
});

test("the time of a pick, by round", () => {
	assert(isDraftPickTime([2]));
	assert(isDraftPickTime([120, 0.5, null]));
	for (const bad of [[], [0], ["2"], 2, [50_000], [Number.NaN]]) {
		assert(!isDraftPickTime(bad), `${bad}`);
	}
	assert.equal(pickTimeOf([5, null, 1], 1), 5);
	assert.isNull(pickTimeOf([5, null, 1], 2));
	assert.equal(pickTimeOf([5, null, 1], 7), 1);
	assert.deepEqual([0.5, 1, 90, 120, 720].map(pickTimeText), [
		"30 seconds",
		"1 minute",
		"90 minutes",
		"2 hours",
		"12 hours",
	]);
	assert(lotteryOver(0, 14) > 14 * 3000);
});

test("a time of day here, as it is there", () => {
	const winter = at("2026-12-25T00:00:00Z");
	assert.equal(
		timeOfDayIn({ minutes: 1200, timeZone: NY }, "Europe/Paris", winter),
		"02:00",
	);
	assert.equal(timeOfDayIn({ minutes: 1200, timeZone: NY }, NY), "20:00");
});
