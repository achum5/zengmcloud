import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { game, league, phase } from "../core/index.ts";
import { getCalendarData } from "./calendar.ts";
import { getUpcoming } from "./schedule.ts";

// A team's month calendar quotes every game to come at the line its
// Upcoming Games box does (Alex 12-16: only the next game had one, the one
// the scores bar was holding).

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(31);
	(idb as any).league = undefined;
	await createArenaLeague(9731);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await game.play(5, conditions);
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

test("every game to come on a team's calendar has the Upcoming Games line", async () => {
	const season = g.get("season");
	for (const tid of [0, 7]) {
		const quoted = new Map(
			(await getUpcoming({ tid })).map((game) => [game.gid, game.spread]),
		);
		const calendar = await getCalendarData(season, tid);

		const toCome = calendar.games.filter(
			(game) => game.homePts === undefined && !game.planned,
		);
		assert.isAbove(toCome.length, 60);
		for (const game of toCome) {
			assert.isDefined(game.spread, `gid ${game.gid}`);
			assert.strictEqual(game.spread, quoted.get(game.gid), `gid ${game.gid}`);
		}
		// Played games keep their score, not a line.
		const played = calendar.games.filter((game) => game.homePts !== undefined);
		assert.isAbove(played.length, 0);
		for (const game of played) {
			assert.isUndefined(game.spread);
		}

		// The Schedule page hands over the lines it already has: the same
		// calendar.
		assert.deepStrictEqual(
			await getCalendarData(season, tid, await getUpcoming({ tid })),
			calendar,
		);
	}

	// The league's calendar (Daily Schedule) shows nights, not lines.
	const all = await getCalendarData(season, "all");
	assert.isTrue(all.games.every((game) => game.spread === undefined));
}, 300_000);
