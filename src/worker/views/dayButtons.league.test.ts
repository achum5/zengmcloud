import { afterAll, assert, beforeAll, test } from "vitest";
import { COLLEGE_GID_MIN } from "../../common/college.ts";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { conditions, createLeague } from "../../test/college/proCollegeRun.ts";
import {
	calendarToday,
	collegeOnlyDates,
} from "../core/collegeLevel/proDays.ts";
import { closeClockDay, getClockDay } from "../core/game/clockDay.ts";
import { game, league, phase, season } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import dailySchedule from "./dailySchedule.ts";

// The bar's two buttons, today's and yesterday's games, on the pro and the
// college side of one league: before a day's first game, once its games are
// all played, after it has ended, and on nights only one side plays (Alex
// 12-28: yesterday opened today). (The pro side on the real clock, a night's
// late games still on past midnight: core/game/clockDay.league.test.ts.)

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(23);
	(idb as any).league = undefined;
	await createLeague(9742, true);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

// Each side's Daily Schedule as its two day buttons open it: today is the top
// bar's date (or, with no games on it, that side's next night), yesterday the
// last night before it that side played.
const checkDays = async () => {
	const date = (await calendarToday())!;
	assert.isDefined(date);
	const days: Record<string, string> = {};
	for (const college of [false, true]) {
		const pageOf = (inputs: Record<string, unknown>) =>
			(dailySchedule as any).load({
				inputs: { season: g.get("season"), college, ...inputs },
				updateEvents: new Set(["firstRun"]),
				prevInputs: undefined,
				prevOutput: {},
				conditions,
			});
		const today = await pageOf({ today: true });
		const yesterday = await pageOf({ yesterday: true });
		const dates: string[] = today.nights
			.filter((night: any) => night.numGames > 0)
			.map((night: any) => night.date);
		const side = college ? "college" : "pro";
		assert.strictEqual(
			today.date,
			dates.find((x) => x >= date),
			`${side} today on ${date}`,
		);
		const last = dates.findLast((x) => x < today.date);
		if (last !== undefined) {
			assert.strictEqual(yesterday.date, last, `${side} yesterday on ${date}`);
			assert.isBelow(yesterday.day, today.day);
		}
		days[side] = today.date;
	}
	return { date, ...days } as { date: string; pro: string; college: string };
};

test("today's and yesterday's games on both sides, nights only one side plays included", async () => {
	// The pros' first week, before the college opener.
	let days = await checkDays();
	assert.strictEqual(days.pro, days.date);
	assert.isAbove(Date.parse(days.college), Date.parse(days.date));
	await game.play(1, conditions);
	await checkDays();

	// The night before one only college plays on.
	const [collegeOnly] = await collegeOnlyDates();
	const before = (await season.getSchedule()).findLast(
		(row) => row.date! < collegeOnly!,
	)!.date!;
	while ((await calendarToday())! < before) {
		await game.play(1, conditions);
	}
	days = await checkDays();
	assert.strictEqual(days.date, before);

	// Its games all played, the day not ended yet: still today on both.
	await game.play(1, conditions, undefined, undefined, { holdDayClose: true });
	assert.isDefined(g.get("dayCloseDue"));
	assert.deepStrictEqual(await checkDays(), days);

	// College's own night, and the next both play.
	await game.closeDay(conditions);
	days = await checkDays();
	assert.strictEqual(days.date, collegeOnly);
	assert.strictEqual(days.college, collegeOnly);
	assert.isAbove(Date.parse(days.pro), Date.parse(days.date));

	// The same on a device that never got one of an earlier night's results:
	// its row is still on the schedule (Alex 12-28: that device was on
	// All-Star Sunday, the league on Friday).
	const missed = (
		await idb.league.getAll("games", IDBKeyRange.lowerBound(COLLEGE_GID_MIN))
	).find((row: any) => row.season === g.get("season"))! as any;
	await idb.league.delete("games", missed.gid);
	delete (await idb.cache.collegeGamesByKey())[missed.gid];
	await idb.cache.schedule.add({
		gid: missed.gid,
		day: missed.day,
		homeTid: missed.teams[0].tid,
		awayTid: missed.teams[1].tid,
	} as any);
	assert.deepStrictEqual(await checkDays(), days);

	// The clock's day, only college's; its end plays it, and that game.
	const clockDay = (await getClockDay())!;
	assert.isTrue(clockDay.collegeOnly);
	assert.include(clockDay.key, collegeOnly!);
	await closeClockDay(clockDay.key, conditions);
	assert.isDefined(
		(await idb.cache.games.get(missed.gid)) ??
			(await idb.league.get("games", missed.gid)),
	);
	const next = await checkDays();
	assert.strictEqual(next.date, days.pro);
	assert.isUndefined((await getClockDay())!.collegeOnly);
}, 600_000);
