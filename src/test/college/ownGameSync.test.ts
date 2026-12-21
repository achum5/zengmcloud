import { afterAll, assert, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { PHASE } from "../../common/constants.ts";
import { connectLeague, idb } from "../../worker/db/index.ts";
import { game, phase } from "../../worker/core/index.ts";
import {
	applyPayloads,
	captureWrites,
	copyInto,
	differences,
	dump,
	loadLeague,
} from "../twoDevices.ts";
import { conditions, createLeague } from "./proCollegeRun.ts";
import {
	collegeGidsTonight,
	playOwnCollegeGame,
} from "../../worker/core/collegeLevel/season.ts";

// A LEAGUE MATE'S OWN COLLEGE GAME IN A SHARED LEAGUE (Alex, 2026-12-08:
// the school a device coaches or follows, watched or simmed for fun where
// someone else is in charge of simming, as the pros' own game). The league
// mate plays his school's game alone (playOwnCollegeGame); what it writes
// goes up the way a shared league sends it (captured, split into payloads,
// gzipped) and is applied on the simming device's copy. The two leagues must
// then be the same, record for record. Then the simming device plays the
// day - the rest of that night with it - and the league mate applies that:
// the same again, and the game played once. Skipped unless OWN_GAME_SYNC is
// set (a few minutes).

const env = (globalThis as any).process?.env ?? {};
const RUN = !!env.OWN_GAME_SYNC;

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(7);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

const LEADER = 9931;
const MATE = 9932;

test.skipIf(!RUN)(
	"a league mate's own college game, then the day: both leagues the same, the game played once",
	{ timeout: 3600 * 1000 },
	async () => {
		await createLeague(LEADER, true);
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		// To the first night with college games.
		for (let i = 0; i < 40 && (await collegeGidsTonight()).length === 0; i++) {
			await game.play(1, conditions);
		}
		const tonight = await collegeGidsTonight();
		assert.isAbove(tonight.length, 1);
		await idb.cache.flush();
		const leader = idb.league;
		const mate = await connectLeague(MATE);
		await copyInto(leader, mate);
		mate.close();

		// The league mate's game.
		await loadLeague(MATE);
		const gid = tonight[0]!;
		const night = (await idb.cache.collegeSchedule()).find(
			(row) => row.gid === gid,
		)!.day;
		const asked: number[][] = [];
		const up = await captureWrites(async () => {
			const played = await playOwnCollegeGame(
				gid,
				false,
				async (_day, gids) => {
					asked.push(gids);
					return true;
				},
			);
			assert.isDefined(played);
		});
		assert.deepEqual(asked, [[gid]]);
		assert.isDefined(await idb.cache.games.get(gid));
		const mateAfterGame = await dump(idb.league);

		// The simming device gets it.
		await loadLeague(LEADER);
		await applyPayloads(up);
		assert.isDefined(await idb.cache.games.get(gid));
		assert.isUndefined(
			(await idb.cache.collegeSchedule()).find((row) => row.gid === gid),
		);
		let problems = differences(await dump(idb.league), mateAfterGame);
		console.log(`after the game: ${up.length} payloads`, problems.slice(0, 30));
		assert.deepEqual(problems, []);

		// It plays the day: the rest of the night with it, not that game.
		const before = await idb.cache.games.get(gid);
		const down = await captureWrites(() => game.play(1, conditions));
		assert.deepEqual(await idb.cache.games.get(gid), before);
		for (const other of tonight) {
			assert.isDefined(await idb.cache.games.get(other), `${other} played`);
		}
		assert.isFalse(
			(await idb.cache.collegeSchedule()).some((row) => row.day <= night),
		);
		const leaderAfterDay = await dump(idb.league);

		// And the league mate gets that.
		await loadLeague(MATE);
		await applyPayloads(down);
		problems = differences(leaderAfterDay, await dump(idb.league));
		console.log(
			`after the day: ${down.length} payloads`,
			problems.slice(0, 30),
		);
		assert.deepEqual(problems, []);
	},
);
