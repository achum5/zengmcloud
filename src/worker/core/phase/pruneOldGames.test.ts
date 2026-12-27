import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import {
	COLLEGE_SAVE_REPLAYS_NATIONAL,
	COLLEGE_SAVE_REPLAYS_PROSPECTS,
	COLLEGE_SAVE_STORIES_RECAP,
	KEEP_BOX_SCORES_YOUR_TEAM,
	SAVE_REPLAYS_ALL_PLAYOFFS,
	SAVE_STORIES_ALL,
} from "../../../common/constants.ts";
import { schoolTid } from "../../../common/college.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { STORES } from "../../db/Cache.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { pruneOldGames } from "./pruneOldGames.ts";

// Save Old Box Scores and Auto-Save Replays, each pick for its own past
// seasons, as a new season starts.

const NOW = 2030;

const IDB_GLOBALS = [
	"IDBCursor",
	"IDBCursorWithValue",
	"IDBDatabase",
	"IDBIndex",
	"IDBKeyRange",
	"IDBObjectStore",
	"IDBOpenDBRequest",
	"IDBRequest",
	"IDBTransaction",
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

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", NOW);
	g.setWithoutSavingToDB("userTid", 0);
	await resetCache({}, { stubFlush: false });
	(idb.cache as any)._db = idb.league;
});

type G = {
	gid: number;
	season: number;
	tids: [number, number];
	playoffs?: boolean;
	note?: boolean;
	kind?: string;
	feat?: boolean;
	prospectRank?: number;
};

const put = async (games: G[], replays: number[]) => {
	const tx = idb.league.transaction(
		["games", "liveGamePlayByPlay"],
		"readwrite",
	);
	for (const game of games) {
		await tx.objectStore("games").put({
			gid: game.gid,
			season: game.season,
			teams: game.tids.map((tid) => ({
				tid,
				pts: 1,
				...(game.feat ? { playerFeat: true } : {}),
			})),
			won: { tid: game.tids[0], pts: 1 },
			lost: { tid: game.tids[1], pts: 0 },
			overtimes: 0,
			att: 0,
			...(game.playoffs ? { playoffs: true } : {}),
			...(game.note ? { note: "n", noteBool: 1 } : {}),
			...(game.kind ? { kind: game.kind, day: 1 } : {}),
			...(game.prospectRank ? { prospectRank: game.prospectRank } : {}),
		} as any);
	}
	for (const gid of replays) {
		const game = games.find((x) => x.gid === gid)!;
		await tx
			.objectStore("liveGamePlayByPlay")
			.put({ gid, season: game.season, playByPlay: [] });
	}
	await tx.done;
};

const left = async () => {
	await idb.cache.flush();
	const games = (await idb.league.getAllKeys("games")) as number[];
	const replays = (await idb.league.getAllKeys(
		"liveGamePlayByPlay",
	)) as number[];
	return { games: new Set(games), replays: new Set(replays) };
};

test("pro: each kind and team for its own past seasons", async () => {
	g.setWithoutSavingToDB("saveOldBoxScores", {
		pastSeasons: 2,
		pastSeasonsType: "all",
		note: "all",
		playoffs: "all",
		tids: [5, KEEP_BOX_SCORES_YOUR_TEAM],
		seasons: { playoffs: 4, "5": 6, "-1": 1 },
	});
	await put(
		[
			{ gid: 1, season: 2029, tids: [1, 2] },
			{ gid: 2, season: 2027, tids: [1, 2] },
			{ gid: 3, season: 2027, tids: [5, 2] },
			{ gid: 4, season: 2023, tids: [5, 2] },
			{ gid: 5, season: 2027, tids: [1, 2], playoffs: true },
			{ gid: 6, season: 2025, tids: [1, 2], playoffs: true },
			{ gid: 7, season: 2020, tids: [1, 2], note: true },
			{ gid: 8, season: 2027, tids: [0, 2] },
			{ gid: 9, season: 2029, tids: [0, 2] },
			{ gid: 10, season: 2030, tids: [1, 2] },
		],
		[],
	);
	await pruneOldGames("pro");
	const { games } = await left();
	assert.deepEqual(
		[...games].sort((a, b) => a - b),
		[1, 3, 5, 7, 9, 10],
	);
});

test("pro: replays for their own seasons, keeping their box scores", async () => {
	g.setWithoutSavingToDB("saveOldBoxScores", {
		pastSeasons: 2,
		pastSeasonsType: "all",
	});
	g.setWithoutSavingToDB("saveReplaysTids", [3, 4, SAVE_REPLAYS_ALL_PLAYOFFS]);
	g.setWithoutSavingToDB("saveReplaysSeasons", { "3": 10, "4": 1 });
	await put(
		[
			// Team 3's: kept 10 seasons, with its box score
			{ gid: 1, season: 2022, tids: [3, 1] },
			{ gid: 2, season: 2019, tids: [3, 1] },
			// Playoffs (no seasons): goes with its box score
			{ gid: 3, season: 2026, tids: [1, 2], playoffs: true },
			{ gid: 4, season: 2029, tids: [1, 2], playoffs: true },
			// Watched, no pick: with its box score
			{ gid: 5, season: 2027, tids: [1, 2] },
			// Team 4's: 1 season, its box score kept longer by All games
			{ gid: 6, season: 2028, tids: [4, 1] },
			{ gid: 7, season: 2029, tids: [4, 1] },
		],
		[1, 2, 3, 4, 5, 6, 7],
	);
	await pruneOldGames("pro");
	const { games, replays } = await left();
	assert.deepEqual(
		[...games].sort((a, b) => a - b),
		[1, 4, 6, 7],
	);
	assert.deepEqual(
		[...replays].sort((a, b) => a - b),
		[1, 4, 7],
	);
});

const cgid = (season: number, n: number) => season * 100000 + n;

test("college: a league from before keeps College Box Score Seasons Kept", async () => {
	g.setWithoutSavingToDB("collegeBoxScoreSeasons", 3);
	await put(
		[
			{
				gid: cgid(2028, 1),
				season: 2028,
				tids: [schoolTid(1), schoolTid(2)],
				kind: "reg",
			},
			{
				gid: cgid(2027, 1),
				season: 2027,
				tids: [schoolTid(1), schoolTid(2)],
				kind: "reg",
			},
			{
				gid: cgid(2027, 2),
				season: 2027,
				tids: [schoolTid(1), schoolTid(2)],
				kind: "reg",
				note: true,
			},
			// A pro game is the pros' business
			{ gid: 1, season: 2020, tids: [1, 2] },
		],
		[cgid(2027, 1)],
	);
	await pruneOldGames("college");
	const { games, replays } = await left();
	assert.deepEqual(
		[...games].sort((a, b) => a - b),
		[1, cgid(2027, 2), cgid(2028, 1)],
	);
	assert.equal(replays.size, 0);
});

test("college: schools and kinds for their own seasons", async () => {
	g.setWithoutSavingToDB("collegeSaveOldBoxScores", {
		pastSeasons: 1,
		pastSeasonsType: "all",
		ncaa: "all",
		tids: [schoolTid(7)],
		seasons: { ncaa: 5, [String(schoolTid(7))]: 3 },
	});
	g.setWithoutSavingToDB("collegeSaveReplaysTids", [
		COLLEGE_SAVE_REPLAYS_NATIONAL,
		COLLEGE_SAVE_REPLAYS_PROSPECTS,
	]);
	g.setWithoutSavingToDB("collegeSaveReplaysSeasons", {
		[String(COLLEGE_SAVE_REPLAYS_NATIONAL)]: 2,
	});
	const a = schoolTid(1);
	const b = schoolTid(2);
	await put(
		[
			{ gid: cgid(2029, 1), season: 2029, tids: [a, b], kind: "reg" },
			{ gid: cgid(2028, 1), season: 2028, tids: [a, b], kind: "reg" },
			{
				gid: cgid(2027, 1),
				season: 2027,
				tids: [schoolTid(7), b],
				kind: "conf",
			},
			{
				gid: cgid(2026, 1),
				season: 2026,
				tids: [schoolTid(7), b],
				kind: "conf",
			},
			{ gid: cgid(2026, 2), season: 2026, tids: [a, b], kind: "ncaa" },
			{ gid: cgid(2024, 1), season: 2024, tids: [a, b], kind: "ncaa" },
			{ gid: cgid(2028, 2), season: 2028, tids: [a, b], kind: "ncaa" },
		],
		[cgid(2026, 2), cgid(2028, 2)],
	);
	await pruneOldGames("college");
	const { games, replays } = await left();
	assert.deepEqual(
		[...games].sort((x, y) => x - y),
		[cgid(2026, 2), cgid(2027, 1), cgid(2028, 2), cgid(2029, 1)],
	);
	// The national tournament's replays: 2 seasons, box scores 5
	assert.deepEqual([...replays], [cgid(2028, 2)]);
});

test("college: top prospects' games, box scores and replays", async () => {
	g.setWithoutSavingToDB("collegeSaveOldBoxScores", {
		pastSeasons: 0,
		pastSeasonsType: "all",
		topProspects: 5,
		seasons: { topProspects: 3 },
	});
	g.setWithoutSavingToDB("collegeSaveReplaysTids", [
		COLLEGE_SAVE_REPLAYS_PROSPECTS,
	]);
	g.setWithoutSavingToDB("collegeSaveReplaysProspects", 2);
	const a = schoolTid(1);
	const b = schoolTid(2);
	await put(
		[
			// Top 5: kept 3 seasons
			{
				gid: cgid(2028, 1),
				season: 2028,
				tids: [a, b],
				kind: "reg",
				prospectRank: 4,
			},
			{
				gid: cgid(2026, 1),
				season: 2026,
				tids: [a, b],
				kind: "reg",
				prospectRank: 1,
			},
			// Not top 5
			{
				gid: cgid(2028, 2),
				season: 2028,
				tids: [a, b],
				kind: "reg",
				prospectRank: 6,
			},
			{ gid: cgid(2029, 1), season: 2029, tids: [a, b], kind: "reg" },
			// Top 2's replay (no seasons: with its box score)
			{
				gid: cgid(2029, 2),
				season: 2029,
				tids: [a, b],
				kind: "reg",
				prospectRank: 2,
			},
		],
		[cgid(2028, 1), cgid(2029, 2)],
	);
	await pruneOldGames("college");
	const { games, replays } = await left();
	assert.deepEqual(
		[...games].sort((x, y) => x - y),
		[cgid(2028, 1), cgid(2029, 2)],
	);
	// 2028's was rank 4, not a top 2 replay: with its box score, kept
	assert.deepEqual(
		[...replays].sort((x, y) => x - y),
		[cgid(2028, 1), cgid(2029, 2)],
	);
});

const putStories = async (gids: number[], alone: number[] = []) => {
	const tx = idb.league.transaction(["games", "gameStories"], "readwrite");
	for (const gid of [...gids, ...alone]) {
		const game = (await tx.objectStore("games").get(gid))!;
		await tx.objectStore("gameStories").put({
			gid,
			season: game.season,
			day: 1,
			numPlays: 1,
			packed: "",
			...(alone.includes(gid) ? { alone: true as const } : {}),
		});
	}
	await tx.done;
};
const storiesLeft = async () => {
	await idb.cache.flush();
	return (await idb.league.getAllKeys("gameStories")) as number[];
};

test("stories go with their box scores, or stay a pick's own seasons", async () => {
	g.setWithoutSavingToDB("saveOldBoxScores", {
		pastSeasons: 2,
		pastSeasonsType: "all",
	});
	g.setWithoutSavingToDB("saveStoriesTids", [
		SAVE_STORIES_ALL,
		SAVE_REPLAYS_ALL_PLAYOFFS,
	]);
	g.setWithoutSavingToDB("saveStoriesSeasons", {
		[SAVE_REPLAYS_ALL_PLAYOFFS]: 5,
	});
	await put(
		[
			{ gid: 1, season: 2029, tids: [1, 2] },
			{ gid: 2, season: 2027, tids: [1, 2] },
			{ gid: 3, season: 2026, tids: [1, 2], playoffs: true },
			{ gid: 4, season: 2024, tids: [1, 2], playoffs: true },
		],
		[],
	);
	await putStories([1, 2, 3, 4]);
	const out = await pruneOldGames("pro");
	const { games } = await left();
	assert.deepEqual([...games], [1, 3]);
	assert.deepEqual(await storiesLeft(), [1, 3]);
	assert.strictEqual(out.stories, 2);
});

test("a pick's seasons end its stories before their box scores", async () => {
	g.setWithoutSavingToDB("saveOldBoxScores", {
		pastSeasons: "all",
		pastSeasonsType: "all",
	});
	g.setWithoutSavingToDB("saveStoriesTids", [SAVE_STORIES_ALL]);
	g.setWithoutSavingToDB("saveStoriesSeasons", { [SAVE_STORIES_ALL]: 1 });
	await put(
		[
			{ gid: 1, season: 2029, tids: [1, 2] },
			{ gid: 2, season: 2028, tids: [1, 2] },
		],
		[],
	);
	await putStories([1, 2]);
	await pruneOldGames("pro");
	assert.deepEqual([...(await left()).games], [1, 2]);
	assert.deepEqual(await storiesLeft(), [1]);
});

test("the last nights of last season put their stories away", async () => {
	g.setWithoutSavingToDB("saveOldBoxScores", {
		pastSeasons: 1,
		pastSeasonsType: "all",
	});
	await put([{ gid: 1, season: 2029, tids: [1, 2] }], []);
	const play = { i: 0, from: 0, to: 1, w: 1, kind: "dunk", pid: 1, t: 0 };
	await idb.cache.recapReels.put({
		gid: 1,
		season: 2029,
		day: 165,
		reel: { events: [{ type: "x" }], plays: [play] },
	} as any);
	await pruneOldGames("pro");
	assert.deepEqual(await storiesLeft(), [1]);
	assert.strictEqual((await idb.merged.gameStories.get(1))!.day, 165);
	assert.lengthOf(
		await idb.merged.gameStories.getAll({ season: 2029, day: 165 }),
		1,
	);
	assert.lengthOf(
		await idb.merged.gameStories.getAll({ season: 2029, day: 164 }),
		0,
	);
});

test("college: the recap games' seasons aren't the others'", async () => {
	g.setWithoutSavingToDB("collegeSaveOldBoxScores", {
		pastSeasons: "all",
		pastSeasonsType: "all",
	});
	g.setWithoutSavingToDB("collegeSaveStoriesTids", [
		COLLEGE_SAVE_STORIES_RECAP,
		schoolTid(3),
	]);
	g.setWithoutSavingToDB("collegeSaveStoriesSeasons", {
		[COLLEGE_SAVE_STORIES_RECAP]: 5,
		[String(schoolTid(3))]: 1,
	});
	const gids = [2027 * 100000 + 1, 2027 * 100000 + 2];
	await put(
		gids.map((gid) => ({
			gid,
			season: 2027,
			tids: [schoolTid(3), schoolTid(4)],
			kind: "conf",
		})),
		[],
	);
	await putStories([gids[0]!], [gids[1]!]);
	await pruneOldGames("college");
	assert.deepEqual(await storiesLeft(), [gids[0]]);
});
