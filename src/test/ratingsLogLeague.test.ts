import { afterAll, assert, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../common/random.ts";
import { PHASE } from "../common/constants.ts";
import type { Player } from "../common/types.ts";
import { idb } from "../worker/db/index.ts";
import { g } from "../worker/util/index.ts";
import { last } from "../common/utils.ts";
import { game, phase, season as seasonCore } from "../worker/core/index.ts";
import { lastLogState, logValues, parseLogDays } from "../common/ratingsLog.ts";
import { conditions, createLeague } from "./college/proCollegeRun.ts";

// A season of daily progs played day by day, its ratings logs checked
// against the rows (common/ratingsLog.ts, player/dailyProgsLeague.ts): after
// every day each log ends on its row as it is, and when the year closes the
// log has the season's days in order, through its last. On league days and
// on the NBA calendar. RATINGS_LOG_GAMES=82 for a full season;
// RATINGS_LOG_OUT=<file> adds a line there with the logs' size a
// player-season.

const env = (globalThis as any).process?.env ?? {};
const GAMES = Number(env.RATINGS_LOG_GAMES ?? 16);
const OUT = env.RATINGS_LOG_OUT as string | undefined;

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(5);
});
afterAll(() => {
	Math.random = realRandom;
});

const inYears = async () =>
	(await idb.cache.players.getAllWithSchools()).filter(
		(p) => p.dailyProgs?.season === g.get("season") && !last(p.ratings).locked,
	);

// Every player in a year: his log ends on his row as it is now.
const assertLogsOnRows = async (when: string) => {
	const players = await inYears();
	assert.isAbove(players.length, 100, when);
	for (const p of players) {
		const log = p.ratingsLog?.[g.get("season")];
		assert.isDefined(log, `${when}: ${p.pid} has no log`);
		assert.deepStrictEqual(
			lastLogState(log!),
			logValues(last(p.ratings) as any),
			`${when}: ${p.pid}`,
		);
	}
};

const playSeason = async (calendar: boolean) => {
	(idb as any).league = undefined;
	await createLeague(calendar ? 7802 : 7801, false, {
		dailyProgs: true,
		numGames: GAMES,
		numGamesPlayoffSeries: [1, 1, 1, 1],
		nbaCalendar: calendar,
	});
	if (g.get("phase") === PHASE.PRESEASON) {
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	}
	const season = g.get("season");
	// (Logs from opening night: whatever the league began with, the years
	// that open at its next preseason. Here, a new league's first season.)
	await assertLogsOnRows("opening night");

	let days = 0;
	while (
		g.get("phase") === PHASE.REGULAR_SEASON ||
		g.get("phase") === PHASE.AFTER_TRADE_DEADLINE ||
		g.get("phase") === PHASE.PLAYOFFS
	) {
		await game.play(1, conditions);
		days += 1;
		if (days % 7 === 0 && g.get("phase") !== PHASE.DRAFT_LOTTERY) {
			await assertLogsOnRows(`day ${days}`);
		}
		assert.isBelow(days, 400);
	}
	assert.strictEqual(g.get("phase"), PHASE.DRAFT_LOTTERY);

	// The year closed: every log through the season's last day, in order.
	const counted = g.get("lastDailyCountdownDay")!;
	let n = 0;
	let chars = 0;
	let changes = 0;
	for (const p of await idb.cache.players.getAllWithSchools()) {
		const log = p.ratingsLog?.[season];
		if (!log) {
			continue;
		}
		n += 1;
		chars += log.open.length + log.days.length;
		const row = p.ratings.findLast((r) => r.season === season)!;
		assert.deepStrictEqual(lastLogState(log), logValues(row as any));
		assert.isDefined(log.end);
		const logDays = parseLogDays(log);
		changes += logDays.reduce((sum, day) => sum + day.changes.length, 0);
		for (const [i, day] of logDays.entries()) {
			assert.isAtMost(day.day, log.end!);
			if (i > 0) {
				assert.isAbove(day.day, logDays[i - 1]!.day);
			}
		}
		if (calendar) {
			assert.isDefined(log.start);
			assert.isUndefined(log.regular);
		} else {
			assert.isUndefined(log.start);
			assert.isAbove(log.regular!, 0);
			// The playoffs' days have their rounds.
			for (const day of logDays) {
				assert.strictEqual(day.round !== undefined, day.day >= log.regular!);
			}
			assert.strictEqual(log.end, counted.day - 1);
		}
	}
	assert.isAbove(n, 300);
	if (OUT !== undefined) {
		const { appendFileSync } = await importNode("node:fs");
		appendFileSync(
			OUT,
			`ratings logs (${calendar ? "calendar" : "league days"}, ${GAMES} games): ${n} players, ${Math.round(chars / n)} chars and ${Math.round(changes / n)} changes a player\n`,
		);
	}

	// Next preseason: a new log for the new season, this one kept.
	await phase.newPhase(PHASE.DRAFT, conditions);
	await phase.newPhase(PHASE.AFTER_DRAFT, conditions);
	await phase.newPhase(PHASE.RESIGN_PLAYERS, conditions);
	await phase.newPhase(PHASE.FREE_AGENCY, conditions);
	await phase.newPhase(PHASE.PRESEASON, conditions);
	const kept = (await inYears()).filter(
		(p: Player) => p.ratingsLog?.[season] && p.ratingsLog[season + 1],
	);
	assert.isAbove(kept.length, 100);
	for (const p of kept) {
		const log = p.ratingsLog![season + 1]!;
		assert.strictEqual(log.days, "");
		assert.deepStrictEqual(
			lastLogState(log),
			logValues(last(p.ratings) as any),
		);
	}
	// (Days left in the schedule, to be sure the next season is one.)
	assert.isAbove(await seasonCore.getDaysLeftSchedule(), -1);
};

test(
	"a season's ratings day by day on league days",
	{ timeout: 30 * 60 * 1000 },
	async () => {
		await playSeason(false);
	},
);

test(
	"a season's ratings day by day on the NBA calendar",
	{ timeout: 30 * 60 * 1000 },
	async () => {
		await playSeason(true);
	},
);
