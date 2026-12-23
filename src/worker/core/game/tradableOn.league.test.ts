import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { game, league, phase, season, trade } from "../index.ts";
import { inCoolOff } from "../smartCpu/tradeRules.ts";
import { shownTradableOn } from "./tradableOn.ts";

// A season under way when every offseason signing went to December 15: the
// waits kept with the old January dates end then too.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(83);
	(idb as any).league = undefined;
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

test("a running season's January waits end December 15", async () => {
	await createArenaLeague(9953);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	const year = g.get("season") - 1;

	const players = (
		await idb.cache.players.indexGetAll("playersByTid", [0, Infinity])
	).slice(0, 3);
	const pids = players.map((p) => p.pid);
	const [resigned, preseason, inSeason] = players as any[];
	resigned.tradableOn = `${year + 1}-01-15`;
	resigned.contracts.push({ ...resigned.contracts.at(-1), type: "reSign" });
	preseason.tradableOn = `${year + 1}-01-01`;
	inSeason.tradableOn = `${year + 1}-02-06`;
	for (const p of players) {
		p.gamesUntilTradable = 40;
	}
	await idb.cache.players.putAll(players);

	const waits = async () =>
		(await Promise.all(pids.map((pid) => idb.cache.players.get(pid)))).map(
			(p) => [p!.tradableOn, p!.gamesUntilTradable > 0],
		);

	await game.play(1, conditions);
	const dec15 = `${year}-12-15`;
	const feb6 = [`${year + 1}-02-06`, true];
	assert.deepEqual(await waits(), [[dec15, true], [dec15, true], feb6]);

	while ((await season.getSchedule(true))[0]!.date! < dec15) {
		assert.deepEqual((await waits())[0], [dec15, true]);
		await game.play(1, conditions);
	}
	assert.deepEqual(await waits(), [
		[undefined, false],
		[undefined, false],
		feb6,
	]);

	// Stopped on December 15 as the update loads: the January waits, kept as
	// they were, are over with no day played. February's isn't.
	assert.isFalse(g.get("godMode"));
	resigned.tradableOn = `${year + 1}-01-15`;
	resigned.gamesUntilTradable = 14;
	preseason.tradableOn = `${year + 1}-01-01`;
	preseason.gamesUntilTradable = 8;
	await idb.cache.players.putAll([resigned, preseason]);
	const now = (await Promise.all(
		pids.map((pid) => idb.cache.players.get(pid)),
	)) as any[];
	assert.deepEqual(
		now.map((p) => [
			trade.isUntradable(p).untradable,
			inCoolOff(p),
			shownTradableOn(p),
		]),
		[
			[false, false, undefined],
			[false, false, undefined],
			[true, true, feb6[0]],
		],
	);

	// The next day played puts what's kept right.
	await game.play(1, conditions);
	assert.deepEqual(await waits(), [
		[undefined, false],
		[undefined, false],
		feb6,
	]);
}, 600_000);
