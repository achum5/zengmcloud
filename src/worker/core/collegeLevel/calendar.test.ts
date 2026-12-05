import { assert, test } from "vitest";
import {
	addDays,
	makeDate,
	weekdayName,
} from "../../../common/calendarDates.ts";
import { collegeDayDate } from "../../../common/college.ts";
import { collegeCalendar } from "./calendar.ts";

const dateOf = (season: number, day: number) => collegeDayDate(season, day);

test("real dates every season: Monday openers, Selection Sunday, title Monday", () => {
	// 2025-26, as it was: Nov 3, Mar 15, Apr 4/6.
	const c = collegeCalendar(2026);
	assert.strictEqual(dateOf(2026, c.opener), "2025-11-03");
	assert.strictEqual(dateOf(2026, c.thanksgiving), "2025-11-27");
	assert.strictEqual(dateOf(2026, c.selectionSunday), "2026-03-15");
	assert.strictEqual(dateOf(2026, c.national[0]![0]), "2026-03-17");
	assert.strictEqual(dateOf(2026, c.national[5]![0]), "2026-04-04");
	assert.strictEqual(dateOf(2026, c.titleGame), "2026-04-06");
	assert.strictEqual(dateOf(2026, c.second[3]![0]), "2026-04-02");
	assert.strictEqual(dateOf(2026, c.second[4]![0]), "2026-04-05");
	// 2024: the title game April 8 (April 1 is too early).
	assert.strictEqual(
		dateOf(2024, collegeCalendar(2024).titleGame),
		"2024-04-08",
	);
	for (let season = 2020; season < 2060; season++) {
		const cal = collegeCalendar(season);
		assert.strictEqual(weekdayName(dateOf(season, cal.opener)), "Monday");
		assert.strictEqual(
			weekdayName(dateOf(season, cal.thanksgiving)),
			"Thursday",
		);
		assert.strictEqual(
			weekdayName(dateOf(season, cal.selectionSunday)),
			"Sunday",
		);
		assert.strictEqual(weekdayName(dateOf(season, cal.titleGame)), "Monday");
		// It all fits in the pro regular season's 174 days.
		assert.isAtMost(cal.titleGame, 174);
		const christmas = makeDate(season - 1, 12, 25);
		for (const day of cal.noGames) {
			const d = dateOf(season, day);
			assert.include(
				[addDays(christmas, -1), christmas, addDays(christmas, 1)],
				d,
			);
		}
	}
});
