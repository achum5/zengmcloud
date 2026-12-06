import { assert, test } from "vitest";
import { collegeDayDate } from "../../../common/college.ts";
import { weekdayOf } from "../../../common/calendarDates.ts";
import { collegeCalendar } from "./calendar.ts";
import { editionDays, quadrantOf } from "./bracketology.ts";

test("editions come out on the real cadence: Tuesdays, then Tue/Fri in February, daily in March", () => {
	const season = 2027;
	const days = editionDays(season);
	const { opener, selectionSunday } = collegeCalendar(season);
	assert.strictEqual(days[0], 0);
	assert.strictEqual(days[1], opener + 8);
	assert.strictEqual(days.at(-1), selectionSunday);
	for (const day of days.slice(1)) {
		const date = collegeDayDate(season, day);
		const weekday = weekdayOf(date);
		const month = Number(date.split("-")[1]);
		if (month === 2) {
			assert.include([2, 5], weekday, date);
		} else if (month !== 3) {
			assert.strictEqual(weekday, 2, date);
		}
	}
	const march = days.filter(
		(day) => collegeDayDate(season, day).split("-")[1] === "03",
	);
	// Every day of March through Selection Sunday.
	assert.strictEqual(march.length, march.at(-1)! - march[0]! + 1);
	assert.isAbove(days.length, 30);
	assert.isBelow(days.length, 45);
});

test("quadrants by opponent rank and site, scaled to the number of schools", () => {
	assert.strictEqual(quadrantOf("home", 30, 365), 0);
	assert.strictEqual(quadrantOf("home", 31, 365), 1);
	assert.strictEqual(quadrantOf("neutral", 50, 365), 0);
	assert.strictEqual(quadrantOf("away", 75, 365), 0);
	assert.strictEqual(quadrantOf("away", 135, 365), 1);
	assert.strictEqual(quadrantOf("away", 240, 365), 2);
	assert.strictEqual(quadrantOf("away", 241, 365), 3);
	assert.strictEqual(quadrantOf("home", 161, 365), 3);
	// Half the schools: half the cutoffs.
	assert.strictEqual(quadrantOf("home", 15, 182), 0);
	assert.strictEqual(quadrantOf("home", 16, 182), 1);
});
