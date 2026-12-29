import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { type LivePage, pageLeaks, readPages } from "../../test/livePages.ts";
import { game, phase, season } from "../core/index.ts";
import setGameAttributes from "../core/league/setGameAttributes.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import dailySchedule from "../views/dailySchedule.ts";
import { getPhaseShown } from "./liveGameGate.ts";
import {
	setLiveClockProvider,
	setLiveSpoilerProvider,
} from "./liveSpoilers.ts";

// EVERY PAGE, WITH A PLAYOFF NIGHT'S GAMES STILL BEING PLAYED LIVE: the
// season's last night (closed at midnight, the bracket drawn, with its late
// games on), and then every kind of night to the title - the play-in's two, a
// first round's, one that ends a series, the Finals' last - with all its games
// in the file. Each page reads as it did going into the night. See
// liveGameGate.pages.league.test.ts, the same over a day of the season.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

const PAGES = [
	"awardRaces",
	"history",
	"historyAll",
	"injuries",
	"leaders",
	"playerFeats",
	"playerRatings",
	"playerStats",
	"playoffs",
	"powerRankings",
	"standings",
	"teamRecords",
	"teamStats",
];
const PICKED_PAGES = ["player", "playerGameLog", "roster", "teamHistory"];

const allowed = [
	// A player's mood, as ALLOWED in livePages.ts.
	/\.willingToSign$/,
	// The badge for the team's next game, which it is playing.
	/injury\.playsThroughNextGame$/,
];

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(37);
	(idb as any).league = undefined;
	await createArenaLeague(9412);
	await setGameAttributes({
		nbaCalendar: true,
		numGames: 10,
		numGamesPlayoffSeries: [3, 3, 3, 3],
	});
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await game.play(5, conditions);
	// (No roster moves between days, as in the test of a season's day.)
	await setGameAttributes({ aiTradesFactor: 0 });
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.FREE_AGENT,
	)) {
		await idb.cache.players.delete(p.pid);
	}
	await idb.cache.flush();
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	setLiveSpoilerProvider(undefined);
	setLiveClockProvider(undefined);
});

// Reads the pages: the league's, and those of a team playing tonight.
const reader = async (tid: number) => {
	const [man] = await idb.cache.players.indexGetAll("playersByTid", tid);
	const params = {
		team: `${g.get("teamInfoCache")[tid]!.abbrev}_${tid}`,
		pid: String(man!.pid),
		season: String(g.get("season")),
	};
	const pages: Record<string, LivePage> = Object.fromEntries([
		...PAGES.map((id) => [id, { id, params: {} }]),
		...PICKED_PAGES.map((id) => [id, { id, params }]),
	]);
	return () => readPages(pages);
};

// Tonight's games simmed and still on: what any page gives away.
const playLive = async () => {
	const today = await season.getSchedule(true);
	const read = await reader(today[0]!.homeTid);
	const before = await read();
	setLiveClockProvider(() => new Set(today.map(({ gid }) => gid)));
	await game.play(1, conditions, undefined, undefined, { holdDayClose: true });
	assert.isDefined(g.get("dayCloseDue"));
	return async () => pageLeaks(before, await read(), { allowed }).slice(0, 40);
};

test("the season's last night, the playoffs drawn with its games on", async () => {
	await phase.newPhase(PHASE.AFTER_TRADE_DEADLINE, conditions);
	for (;;) {
		const rows = await idb.cache.schedule.getAll();
		if (rows.every(({ day }) => day === rows[0]!.day)) {
			break;
		}
		await game.play(1, conditions);
	}
	const leaks = await playLive();
	assert.deepEqual(await leaks(), []);
	await game.closeDay(conditions);
	assert.strictEqual(g.get("phase"), PHASE.PLAYOFFS);
	assert.strictEqual(await getPhaseShown(), PHASE.AFTER_TRADE_DEADLINE);
	assert.deepEqual(await leaks(), []);
	setLiveClockProvider(undefined);
}, 600_000);

// (Alex 2026-12-29: today's button opened opening night, yesterday's today.)
test("a game of an earlier night still on here: the league is on its own day", async () => {
	const pageOf = (inputs: Record<string, unknown>) =>
		(dailySchedule as any).load({
			inputs: { season: g.get("season"), ...inputs },
			updateEvents: new Set(["firstRun"]),
			prevInputs: undefined,
			prevOutput: {},
			conditions,
		});
	const [left] = await season.getSchedule(true);
	await game.play(1, conditions);
	const [yesterday] = await season.getSchedule(true);
	await game.play(1, conditions);
	const tonight = await season.getSchedule(true);
	const { day, date } = tonight[0]!;

	const check = async (when: string) => {
		const today = await pageOf({ today: true });
		assert.strictEqual(today.day, day, `today, ${when}`);
		assert.strictEqual(today.todayDay, day, when);
		assert.strictEqual(today.calendar.today, date, when);
		assert.isTrue(today.isToday, when);
		assert.strictEqual(
			(await pageOf({ yesterday: true })).day,
			yesterday!.day,
			`yesterday, ${when}`,
		);
	};
	setLiveClockProvider(() => new Set([left!.gid]));
	await check("before tonight's games");

	// Tonight's played and on too, the night not over.
	const gids = tonight.map(({ gid }) => gid);
	setLiveClockProvider(() => new Set([left!.gid, ...gids]));
	await game.play(1, conditions, undefined, undefined, { holdDayClose: true });
	await check("tonight's on");
	await game.closeDay(conditions);
	await check("tonight's on, the next night drawn up");
	setLiveClockProvider(undefined);
}, 600_000);

test("every night of the playoffs, to the title", async () => {
	let ended = 0;
	let nights = 0;
	while (g.get("phase") === PHASE.PLAYOFFS) {
		nights += 1;
		const round = async () =>
			(await idb.cache.playoffSeries.get(g.get("season")))!;
		const over = async () =>
			(await round()).series
				.flat()
				.filter(({ home, away }) => away && Math.max(home.won, away.won) === 2)
				.length;
		const was = await over();
		const { currentRound } = await round();
		const leaks = await playLive();
		const given = await leaks();
		assert.deepEqual(given, [], `night ${nights} (round ${currentRound})`);
		ended += (await over()) - was;
		setLiveClockProvider(undefined);
		await game.closeDay(conditions);
	}
	assert.strictEqual(g.get("phase"), PHASE.DRAFT_LOTTERY);
	assert.isAbove(ended, 10);
}, 900_000);
