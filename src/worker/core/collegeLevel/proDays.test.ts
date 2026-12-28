import { assert, test } from "vitest";
import { addDays } from "../../../common/calendarDates.ts";
import { collegeDayDate } from "../../../common/college.ts";
import { saveCollegeSchedule } from "../../../test/college/schedule.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { collegeCalendar } from "./calendar.ts";
import { makeEvents } from "./postseason.ts";
import { PHASE } from "../../../common/constants.ts";
import { season as seasonCore } from "../index.ts";
import {
	calendarToday,
	collegeClock,
	collegeDaysShownAs,
	collegeOnlyDates,
	collegeShownToday,
	proDaysBefore,
	makeCollegeDayMap,
	packNights,
	saveCollegeDayMap,
	shownCollegeDay,
} from "./proDays.ts";
import { makeSchools } from "./setup.ts";

const SEASON = 2027;

// A college season's schedule and a pro one of `numDays` days (dated from
// `opener` a night apart when given) in the cache.
const setUp = async (numDays: number, opener?: string) => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("nbaCalendar", opener !== undefined);
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	await resetCache();
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	const { eventDays } = makeEvents(schools, SEASON);
	await saveCollegeSchedule(schools, { eventDays });
	for (let day = 1; day <= numDays; day++) {
		await idb.cache.schedule.put({
			gid: day,
			day,
			homeTid: 0,
			awayTid: 1,
			...(opener !== undefined ? { date: addDays(opener, 2 * (day - 1)) } : {}),
		} as any);
	}
	return { eventDays, schools };
};

test("packing: no one twice on a day, in order, about where its date is", () => {
	const nights = [
		{ day: 1, who: new Set([1, 2]) },
		{ day: 2, who: new Set([3, 4]) },
		{ day: 3, who: new Set([1, 3]) },
		{ day: 4, who: new Set([2, 4]) },
		{ day: 9, who: new Set([1, 2]) },
	];
	const out = packNights(nights, 10, (day) => day - 1);
	assert.deepStrictEqual([...out.values()], [0, 1, 2, 3, 8]);
	// Tight: 3 days for 5 nights where 1+2 and 3+4 can share.
	const tight = packNights(nights, 3, (day) => day - 1);
	assert.deepStrictEqual([...tight.values()], [0, 0, 1, 1, 2]);
	// Not enough days: squeezed, in order.
	const squeezed = packNights(nights, 2, () => 0);
	const values = [...squeezed.values()];
	assert.deepStrictEqual(values, [...values].sort());
	assert.isAtMost(Math.max(...values), 1);
});

test("days: each pro day plays its college nights, no school twice", async () => {
	const { eventDays } = await setUp(89);
	const map = (await makeCollegeDayMap({ eventDays, fresh: true }))!;
	assert.isFalse(map.dated);
	const cal = collegeCalendar(SEASON);
	assert.isAtLeast(map.days.length, cal.titleGame);
	// In order, every pro day 1-89, the title game on a pro day.
	for (let i = 1; i < map.days.length; i++) {
		assert.isAtLeast(map.days[i]!, map.days[i - 1]!);
	}
	assert.isAtMost(map.days[cal.titleGame - 1]!, 89);
	// No school twice on a pro day.
	const seen = new Set<string>();
	for (const game of await idb.cache.collegeSchedule()) {
		const proDay = map.days[game.day - 1]!;
		for (const tid of [game.homeTid, game.awayTid]) {
			const key = `${proDay}-${tid}`;
			assert.isFalse(seen.has(key), key);
			seen.add(key);
		}
	}
	// The college opener (Nov ~2) comes about a tenth of the way in.
	const openerDay = map.days[cal.opener - 1]!;
	assert.isAtLeast(openerDay, 4);
	assert.isAtMost(openerDay, 12);

	await saveCollegeDayMap(map);
	assert.strictEqual(shownCollegeDay(SEASON, cal.opener), openerDay);
	assert.include(collegeDaysShownAs(SEASON, openerDay), cal.opener);
	const clock = (await collegeClock())!;
	assert.strictEqual(clock.proToday, 1);
	assert.strictEqual(clock.playedThrough, 0);
});

test("real calendar: a college night goes with the pro night of its date", async () => {
	// Pro nights every other day from Oct 21.
	const opener = collegeDayDate(SEASON, 1);
	await setUp(89, opener);
	const map = (await makeCollegeDayMap({ fresh: true }))!;
	assert.isTrue(map.dated);
	const cal = collegeCalendar(SEASON);
	// College day 1 is the pro opener's date; day 2 (no pro game) goes with
	// day 3's pro night (pro day 2).
	assert.strictEqual(map.days[0], 1);
	assert.strictEqual(map.days[1], 2);
	assert.strictEqual(map.days[2], 2);
	assert.strictEqual(map.days[cal.titleGame - 1], Math.ceil(cal.titleGame / 2));
	await saveCollegeDayMap(map);
	// Dated nights show as themselves.
	assert.strictEqual(shownCollegeDay(SEASON, 40), 40);
});

test("real calendar: a date only college plays on is a day of its own", async () => {
	// Pro nights every other day from Oct 21: college's even days have no
	// pro games (an All-Star break's worth of them, one at a time).
	const opener = collegeDayDate(SEASON, 1);
	await setUp(89, opener);
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	await saveCollegeDayMap((await makeCollegeDayMap({ fresh: true }))!);
	const college = await idb.cache.collegeSchedule();
	const night = Math.min(
		...college.map((game) => game.day).filter((day) => day % 2 === 0),
	);
	const date = collegeDayDate(SEASON, night);
	// Played up to it: the pros through the night before, college too.
	for (const game of college) {
		if (game.day < night) {
			await idb.cache.schedule.delete(game.gid);
		}
	}
	for (const game of await idb.cache.schedule.getAll()) {
		if (game.date !== undefined && game.date < date) {
			await idb.cache.schedule.delete(game.gid);
		}
	}
	const proDate = (await seasonCore.getSchedule())[0]!.date!;
	assert.strictEqual(proDate, addDays(date, 1));

	const clock = (await collegeClock())!;
	assert.deepStrictEqual(clock.collegeOnly, { night, date });
	assert.strictEqual(clock.tonightThrough, night);
	assert.strictEqual(await collegeShownToday(clock), night);
	assert.strictEqual(await calendarToday(), date);
	const dates = await collegeOnlyDates();
	assert.strictEqual(dates[0], date);
	// The pros' next night is a day away, the one after that two.
	assert.strictEqual(await proDaysBefore(night + 1), 1);
	assert.strictEqual(await proDaysBefore(night + 2), 2);
	assert.strictEqual(
		await seasonCore.getDaysLeftSchedule(),
		(await seasonCore.getSchedule()).length + dates.length,
	);

	// A game of a night already over, left behind on this device (its result
	// never got here): no day of its own, and it holds none back (Alex 12-28:
	// a league mate's device had All-Star Sunday as today on the Friday).
	const stray = college.find((game) => game.day < night)!;
	await idb.cache.schedule.add(stray as any);
	assert.deepStrictEqual(await collegeClock(), clock);
	assert.strictEqual(await calendarToday(), date);
	assert.deepStrictEqual(await collegeOnlyDates(), dates);
	await idb.cache.schedule.delete(stray.gid);

	// Its night played: the pros' night is today.
	for (const game of await idb.cache.collegeSchedule()) {
		if (game.day === night) {
			await idb.cache.schedule.delete(game.gid);
		}
	}
	const next = (await collegeClock())!;
	assert.isUndefined(next.collegeOnly);
	assert.strictEqual(await calendarToday(), proDate);

	// That pro night's games played, its college night not yet (the day's
	// end, playCollegeDay, plays it): not a day of its own.
	const [pro] = await seasonCore.getSchedule();
	g.setWithoutSavingToDB("lastDailyCountdownDay", {
		season: SEASON,
		phase: PHASE.REGULAR_SEASON,
		day: pro!.day - 1,
	});
	await idb.cache.games.put({ ...pro!, season: SEASON } as any);
	await idb.cache.schedule.delete(pro!.gid);
	const dayEnd = (await collegeClock())!;
	assert.isUndefined(dayEnd.collegeOnly);
	assert.strictEqual(dayEnd.tonightThrough, night + 1);
	assert.strictEqual(await calendarToday(), proDate);
	assert.notInclude(await collegeOnlyDates(), proDate);
	assert.strictEqual(
		(await collegeClock({ dayOver: true }))!.playedThrough,
		night + 1,
	);

	// Not in the pros' regular season: none.
	g.setWithoutSavingToDB("phase", PHASE.PRESEASON);
	assert.deepStrictEqual(await collegeOnlyDates(), []);
});
