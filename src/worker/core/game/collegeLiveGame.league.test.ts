import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g, local } from "../../util/index.ts";
import { game, phase } from "../index.ts";
import {
	conditions,
	createLeague,
} from "../../../test/college/proCollegeRun.ts";
import {
	collegeGamesTonight,
	collegeTonightThrough,
} from "../collegeLevel/season.ts";
import { setLiveBroadcastStartHook } from "../sync/liveBroadcastHook.ts";
import { setSyncEngine } from "../sync/engineHolder.ts";
import { setupSimDayFence, teardownSimDayFence } from "../sync/simDayFence.ts";

// A school's game watched or simmed alone goes through BBGM's own game.play,
// as a pro game does (Alex, 2026-12-08: college the same code as BBGM, only a
// different league): everything around the game - the playback reaching its
// page, the live broadcast, the stats popover as the men stood going in -
// is the pro game's.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(5);
	(idb as any).league = undefined;
	await createLeague(9521, true);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
}, 900_000);

afterAll(() => {
	Math.random = realRandom;
	// (The watched game's playback is over: test files share a worker.)
	local.liveSimGid = undefined;
	local.liveSimRatingsStatsPopoverPlayers = undefined;
	setLiveBroadcastStartHook(() => {});
});

// Tonight's college games: pro days played till some go with the next one.
const tonight = async () => {
	for (let i = 0; i < 40 && !(await collegeGamesTonight()); i++) {
		await game.play(1, conditions);
	}
	const through = await collegeTonightThrough();
	assert.isDefined(through);
	return (await idb.cache.collegeSchedule())
		.filter((game) => game.day <= through!)
		.sort((a, b) => a.day - b.day || a.gid - b.gid);
};

test(
	"a school's game watched live plays out through game.play, as a pro game's",
	{ timeout: 300_000 },
	async () => {
		const [watched] = await tonight();
		assert.isDefined(watched);
		const broadcast: { gid: number; plays: number }[] = [];
		setLiveBroadcastStartHook((gid, playByPlay) => {
			broadcast.push({ gid, plays: playByPlay.length });
		});

		const delivered = await game.play(1, conditions, watched!.gid, true);

		assert.isTrue(delivered);
		// Its page alone calls it over, and the room is offered it.
		assert.strictEqual(local.liveSimGid, watched!.gid);
		assert.strictEqual(broadcast.length, 1);
		assert.strictEqual(broadcast[0]!.gid, watched!.gid);
		assert.isAbove(broadcast[0]!.plays, 100);

		// Saved, with its replay stamped live.
		const box = await idb.merged.games.get(watched!.gid);
		assert.isDefined(box);
		const replay = await idb.merged.liveGamePlayByPlay.get(watched!.gid);
		assert.isDefined(replay?.liveAt);

		// The stats popover has each man as he stood going in.
		const popover = local.liveSimRatingsStatsPopoverPlayers;
		assert.isDefined(popover);
		const starter = box!.teams[0].players.find((p: any) => p.min > 0);
		assert.isDefined(starter);
		const after = await idb.cache.players.get(starter.pid);
		const gpAfter = after!.stats.at(-1)?.gp ?? 0;
		assert.strictEqual(
			popover![starter.pid]!.stats.at(-1)?.gp ?? 0,
			gpAfter - 1,
		);
	},
);

test(
	"a school's game simmed alone plays through game.play, nothing to watch",
	{ timeout: 300_000 },
	async () => {
		const [simmed] = await tonight();
		assert.isDefined(simmed);
		const delivered = await game.play(1, conditions, simmed!.gid);
		assert.isFalse(delivered);
		assert.isDefined(await idb.merged.games.get(simmed!.gid));
		assert.isUndefined(local.liveSimRatingsStatsPopoverPlayers);
		assert.isFalse(
			(await idb.cache.collegeSchedule()).some(
				(game) => game.gid === simmed!.gid,
			),
		);
	},
);

// A shared league, as this device sees it: a league mate, not in charge of
// simming. Everything else the sync layer would do is a no-op.
const leagueMate = () =>
	new Proxy(
		{
			isAuthority: () => false,
			inAdvance: () => false,
			pendingUploadCount: async () => 0,
		} as Record<string, unknown>,
		{
			get: (target, key: string) =>
				key in target ? target[key] : async () => undefined,
		},
	) as any;

test(
	"in a shared league, a league mate's school game is claimed as its own slice and played alone",
	{ timeout: 300_000 },
	async () => {
		const games = await tonight();
		const firstNight = games[0]!.day;
		const night = games.filter((game) => game.day === firstNight);
		const own = night[0]!;
		const claims: { day: number; gids: number[] }[] = [];
		const completed: number[][] = [];
		setupSimDayFence({
			claimSimDay: async (_stage: string, day: number, gids: number[]) => {
				claims.push({ day, gids });
				return true;
			},
			completeSimDay: async (_stage: string, _day: number, gids: number[]) => {
				completed.push(gids);
			},
		} as any);
		setSyncEngine(leagueMate());
		try {
			const delivered = await game.play(1, conditions, own.gid, true);
			assert.isTrue(delivered);
			assert.deepEqual(
				claims.map((claim) => claim.gids),
				[[own.gid]],
			);
			assert.deepEqual(completed, [[own.gid]]);
			const box: any = await idb.merged.games.get(own.gid);
			assert.strictEqual(box.fenceDay, claims[0]!.day);
			// The rest of its night is left to the day.
			const left = await idb.cache.collegeSchedule();
			for (const other of night.slice(1)) {
				assert.isTrue(left.some((game) => game.gid === other.gid));
			}
		} finally {
			setSyncEngine(undefined);
			teardownSimDayFence();
		}
	},
);

test(
	"a school's game that isn't tonight's isn't played",
	{ timeout: 300_000 },
	async () => {
		const through = await collegeTonightThrough();
		const later = (await idb.cache.collegeSchedule()).find(
			(game) => game.day > through!,
		);
		assert.isDefined(later);
		const delivered = await game.play(1, conditions, later!.gid, true);
		assert.isFalse(delivered);
		assert.isUndefined(await idb.merged.games.get(later!.gid));
		assert.strictEqual(g.get("phase"), PHASE.REGULAR_SEASON);
	},
);
