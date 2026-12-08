import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { addDays } from "../../../common/calendarDates.ts";
import { collegeDayDate } from "../../../common/college.ts";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { saveCollegeSchedule } from "../../../test/college/schedule.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { collegeCalendar } from "./calendar.ts";
import { makeEvents } from "./postseason.ts";
import { collegeClock, makeCollegeDayMap, proDaysPlayed } from "./proDays.ts";
import { catchUpCollegeSeason } from "./season.ts";
import { collegeInjuryWatch } from "./injuryDays.ts";
import { DEFAULT_REGULAR_SEASON_RATE } from "../game/calendarTicks.ts";
import { makeSchools } from "./setup.ts";
import { schoolSeasonNow } from "./read.ts";
import { DAYS_PER_WEEK } from "./recruiting.ts";

// COLLEGE TURNED ON WITH THE PRO SEASON UNDER WAY (League Settings' Turn On
// College in the regular season, Alex 2026-12-07): the college season plays
// from its opening night up to the pros' today, as if it had been on all
// along.

const SEASON = 2027;
const PRO_DAYS = 89;

const IDB_GLOBALS = [
	"IDBCursor",
	"IDBCursorWithValue",
	"IDBDatabase",
	"IDBIndex",
	"IDBObjectStore",
	"IDBOpenDBRequest",
	"IDBRequest",
	"IDBTransaction",
	"IDBKeyRange",
] as const;
const previousGlobals = new Map<string, unknown>();

beforeAll(async () => {
	for (const name of [...IDB_GLOBALS, "indexedDB"]) {
		previousGlobals.set(name, (globalThis as any)[name]);
	}
	for (const name of IDB_GLOBALS) {
		(globalThis as any)[name] = fakeIndexedDB[name];
	}
	globalThis.indexedDB = new fakeIndexedDB.IDBFactory();
	resetG();
	idb.league = await connectLeague(1);
});

afterAll(() => {
	idb.league.close();
	// @ts-expect-error
	idb.league = undefined;
	for (const [name, value] of previousGlobals) {
		if (value === undefined) {
			delete (globalThis as any)[name];
		} else {
			(globalThis as any)[name] = value;
		}
	}
});

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(11);
	return () => {
		Math.random = realRandom;
	};
});

// A pro schedule of PRO_DAYS days (a night apart every other date from the
// college season's first date when `dated`), the first `played` of them
// already played: their games in the games store, the rest on the schedule.
// `boxScores`: false, the played days' games aren't in the games store (not
// saved, or a league file exported without them: Alex's 2026-12-07 file).
const putProSeason = async (
	played: number,
	dated: boolean,
	boxScores = true,
) => {
	const opener = collegeDayDate(SEASON, 1);
	for (let day = 1; day <= PRO_DAYS; day++) {
		const row = {
			gid: day,
			day,
			homeTid: 0,
			awayTid: 1,
			...(dated ? { date: addDays(opener, 2 * (day - 1)) } : {}),
		};
		if (day <= played) {
			if (!boxScores) {
				continue;
			}
			await idb.cache.games.put({
				...row,
				season: SEASON,
				teams: [{ tid: 0 }, { tid: 1 }],
			} as any);
		} else {
			await idb.cache.schedule.put(row as any);
		}
	}
};

// The map a season gets when it starts with the pros' (all their days on the
// schedule) and when it starts with `played` of them already played: the
// same, nights already past going with the days the pros played them on.
for (const dated of [false, true]) {
	test(`${dated ? "real calendar" : "days"}: nights already past go with the pro days already played`, async () => {
		const maps = [];
		for (const played of [0, 40]) {
			// (The same schools and schedule both times.)
			Math.random = makeSeededRandom(11);
			resetG();
			g.setWithoutSavingToDB("season", SEASON);
			g.setWithoutSavingToDB("collegeLevel", true);
			g.setWithoutSavingToDB("nbaCalendar", dated);
			const { confs, schools } = makeSchools();
			g.setWithoutSavingToDB("collegeConfs", confs);
			await resetCache();
			for (const s of schools) {
				await idb.cache.schools.put(s);
			}
			const { eventDays } = makeEvents(schools, SEASON);
			await saveCollegeSchedule(schools, { eventDays });
			await putProSeason(played, dated);
			assert.strictEqual((await proDaysPlayed()).length, played);
			maps.push(await makeCollegeDayMap({ eventDays, fresh: true }));
		}
		assert.strictEqual(maps[1]!.dated, dated);
		assert.deepStrictEqual(maps[1], maps[0]);
	});
}

for (const boxScores of [true, false]) {
	test(
		`turned on at mid-January (${boxScores ? "with" : "without"} the pros' box scores): the college season so far is played, nothing after today`,
		{ timeout: 600_000 },
		async () => {
			resetG();
			g.setWithoutSavingToDB("season", SEASON);
			g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
			g.setWithoutSavingToDB("nbaCalendar", true);
			g.setWithoutSavingToDB("collegeLevel", true);
			// (No Global Settings School Info.)
			idb.meta = {
				get: async () => undefined,
				put: async () => {},
			} as any;
			await resetCache({});
			// Pro day 43 is Jan 15 (2 dates a day from Oct 21 of 2026).
			const playedDays = 42;
			await putProSeason(playedDays, true, boxScores);
			const opener = collegeDayDate(SEASON, 1);
			const lastPlayed = addDays(opener, 2 * (playedDays - 1));

			let ticks = 0;
			let countdowns = 0;
			collegeInjuryWatch.onCountDown = (n) => {
				ticks += n;
				countdowns += 1;
			};
			let nights;
			try {
				nights = await catchUpCollegeSeason();
			} finally {
				delete collegeInjuryWatch.onCountDown;
			}
			assert.strictEqual((await idb.cache.schools.getAll()).length, 365);
			// Injuries counted down at the end of each pro day played, by the
			// classic days the calendar's clock came to through the last one
			// (with box scores or not; no classic count stored: the NBA's
			// rate).
			assert.strictEqual(countdowns, playedDays);
			assert.strictEqual(
				ticks,
				Math.floor(
					(2 * (playedDays - 1) + 1) * DEFAULT_REGULAR_SEASON_RATE + 1e-9,
				),
			);

			// Every night before today played, none from today on.
			const cal = collegeCalendar(SEASON);
			const clock = (await collegeClock())!;
			assert.strictEqual(clock.proToday, playedDays + 1);
			const left = await idb.cache.collegeSchedule();
			const firstLeft = Math.min(...left.map((game) => game.day));
			assert.isAbove(firstLeft, clock.playedThrough);
			assert.strictEqual(nights, clock.playedThrough);
			assert.isTrue(collegeDayDate(SEASON, firstLeft) > lastPlayed);
			// ~365 schools x 14-16 games by mid-January.
			let games = 0;
			for (const school of await idb.cache.schools.getAll()) {
				const row = (await schoolSeasonNow(school.sid, SEASON))!;
				games += row.won + row.lost;
			}
			assert.isAbove(games / 365, 13);
			assert.isBelow(games / 365, 19);

			// A Top 25 every week since the opener, recruiting through last week.
			const polls = g.get("schoolPolls")!;
			const weeks = Math.floor(
				(clock.playedThrough - (cal.opener - 1)) / DAYS_PER_WEEK,
			);
			assert.strictEqual(polls.weeks.length, weeks + 1);
			assert.strictEqual(
				g.get("collegeRecruitWeek"),
				Math.floor(clock.playedThrough / DAYS_PER_WEEK),
			);
		},
	);
}

// Turned on with the pros on their last day, past the pro day the map's last
// night goes with (a league without Real Calendar): the clock has every
// night played (Infinity), and the whole college season is caught up - then
// it stops (it played on forever before 2026-12-08).
test(
	"turned on at the pros' last day: the whole college season is played, then it stops",
	{ timeout: 600_000 },
	async () => {
		resetG();
		g.setWithoutSavingToDB("season", SEASON);
		g.setWithoutSavingToDB("phase", PHASE.AFTER_TRADE_DEADLINE);
		g.setWithoutSavingToDB("nbaCalendar", false);
		g.setWithoutSavingToDB("collegeLevel", true);
		idb.meta = {
			get: async () => undefined,
			put: async () => {},
		} as any;
		await resetCache({});
		await putProSeason(PRO_DAYS - 1, false);

		const nights = await catchUpCollegeSeason();
		const clock = (await collegeClock())!;
		assert.strictEqual(clock.proToday, PRO_DAYS);
		assert.strictEqual(clock.playedThrough, Infinity);
		assert.strictEqual(nights, g.get("collegeDayMaps")![SEASON]!.days.length);
		assert.isAtLeast(nights, collegeCalendar(SEASON).titleGame);
		// Nothing left to play, brackets through their title games: a full
		// season's games (~30 a school).
		assert.strictEqual((await idb.cache.collegeSchedule()).length, 0);
		let games = 0;
		for (const school of await idb.cache.schools.getAll()) {
			const row = (await schoolSeasonNow(school.sid, SEASON))!;
			games += row.won + row.lost;
		}
		assert.isAbove(games / 365, 28);
	},
);
