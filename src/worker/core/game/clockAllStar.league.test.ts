import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { clockGame, clockGameLive } from "../../../common/clockGame.ts";
import type { LeagueClock } from "../../../common/leagueClock.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { isAllStarGame } from "../../../common/specialGames.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { idb } from "../../db/index.ts";
import { liveClockGids } from "../../util/clockGames.ts";
import { gamesGoingIn } from "../../util/gamesGoingIn.ts";
import { getLiveShown } from "../../util/liveGameShown.ts";
import { g } from "../../util/index.ts";
import { setLiveClockProvider } from "../../util/liveSpoilers.ts";
import allStarHistory from "../../views/allStarHistory.ts";
import allStarTeams from "../../views/allStarTeams.ts";
import dailySchedule from "../../views/dailySchedule.ts";
import { allStar, game, league, phase, season } from "../index.ts";
import { closeClockDay, getClockDay, simTips } from "./clockDay.ts";

// THE ALL-STAR GAME ON THE REAL CLOCK: it tips by itself and is live like any
// other, its two sides named as teams on every card, and nothing of how it
// ended shows till it's over.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

const load = (view: any, inputs: Record<string, unknown>) =>
	view.load({
		inputs,
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions,
	});
const today = () =>
	load(dailySchedule, { season: g.get("season"), today: true });
const namesOf = (row: any) => row.teams.map((t: any) => t.branding?.name);

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(83);
	(idb as any).league = undefined;
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	setLiveClockProvider(undefined);
	changeTracker.disable();
	changeTracker.reset();
});

test("the All-Star Game tips by the clock, live like any other", async () => {
	await createArenaLeague(9961);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	const nextIsAllStar = async () => {
		const { homeTid, awayTid } = (await season.getSchedule(true))[0]!;
		return isAllStarGame(homeTid, awayTid);
	};
	while (!(await nextIsAllStar())) {
		await game.play(1, conditions);
	}

	// (Picked as the game is next: pickWhenNext, or the All-Star page.)
	await allStar.getOrCreate(g.get("season"));

	// To come: its tip, its sides and each one's man.
	const day = (await getClockDay())!;
	assert.deepEqual(day.tips, [20 * 60]);
	const before = await today();
	assert.strictEqual(before.upcoming.length, 1);
	const { gid, tip } = before.upcoming[0];
	assert.strictEqual(tip, 20 * 60);
	const names = namesOf(before.upcoming[0]);
	assert.isTrue(names.every(Boolean));
	assert.notStrictEqual(names[0], names[1]);
	for (const tid of [-1, -2]) {
		assert.isDefined(before.topPlayers.playersByTid[tid][0].pid);
	}

	// Its tip comes.
	setLiveClockProvider(liveClockGids);
	const clock: LeagueClock = {
		opensAt: Date.now() - 60_000,
		closesAt: Date.now() + 120 * 60_000,
		fromEt: day.fromEt,
	};
	await simTips({ key: day.key, through: tip, clock }, conditions);
	const row = (await idb.cache.games.get(gid))!;
	assert.isTrue(clockGameLive(clockGame(row)!, Date.now()));
	const stored = (await idb.cache.allStars.get(g.get("season")))!;
	assert.strictEqual(stored.gid, gid);
	assert.isDefined(stored.mvp);

	const during = await today();
	assert.strictEqual(during.completed.length, 0);
	assert.isTrue(during.upcoming[0].live);
	assert.deepEqual(namesOf(during.upcoming[0]), names);
	assert.isUndefined(during.upcoming[0].teams[0].won);
	const goingIn = (await gamesGoingIn([row])).get(gid)!;
	assert.deepEqual(
		goingIn.sides!.map((side) => side.name),
		names,
	);

	// Nothing of how it ended, here or on its MVP's page.
	const history = async () =>
		(await load(allStarHistory, {})).allAllStars.at(-1);
	assert.isUndefined((await history()).score);
	assert.isUndefined((await history()).mvp);
	const teams = () => load(allStarTeams, { season: g.get("season") });
	assert.isUndefined((await teams()).gid);
	assert.isTrue((await teams()).nextGameIsAllStar);
	const mvp = (await idb.cache.players.get(stored.mvp!.pid))!;
	const mvps = (p: typeof mvp) =>
		p.awards.filter(({ type }) => type === "All-Star MVP").length;
	assert.strictEqual(mvps(mvp), 1);
	assert.strictEqual(mvps((await getLiveShown())!.player(mvp)), 0);

	// The day ends; and once the game is over, its final is on its card.
	await closeClockDay(day.key, conditions);
	assert.notStrictEqual((await getClockDay())!.key, day.key);
	setLiveClockProvider(undefined);
	const after = await load(dailySchedule, {
		season: g.get("season"),
		day: row.day,
	});
	assert.strictEqual(after.completed.length, 1);
	assert.deepEqual(namesOf(after.completed[0]), names);
	assert.deepEqual((await history()).score, stored.score);
	assert.strictEqual((await teams()).gid, gid);
}, 600_000);
