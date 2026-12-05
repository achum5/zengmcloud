import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { putCollegeLine } from "../../test/college/collegeLines.ts";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../common/constants.ts";
import {
	COLLEGE_BOX_STATS,
	COLLEGE_TEAM_STATS,
	type LegacySchoolSeason,
} from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";

import playerStats from "./playerStats.ts";
import playerRatings from "./playerRatings.ts";
import transactions from "./transactions.ts";
import news from "./news.ts";

// College stage 29: the Watch List filter on the college side of the pages
// that have it for the pros (team "college_watch").

const SEASON = 2030;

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

const cidOf = (sid: number) => (sid < 2 ? 0 : 1);

const school = (sid: number) => ({
	sid,
	cid: cidOf(sid),
	region: `Region${sid}`,
	name: `Name${sid}`,
	abbrev: `S${sid}`,
	colors: ["#000000", "#ffffff", "#000000"] as [string, string, string],
	state: "NY",
	prestige: 50,
	facilities: 50,
	pop: 1.5,
	stadiumCapacity: 10000,
});

const schoolSeason = (
	sid: number,
	won: number,
	lost: number,
	season = SEASON,
	tourneyRoundsWon = -1,
): LegacySchoolSeason => ({
	rid: legacyRid(season, sid),
	sid,
	season,
	cid: cidOf(sid),
	gp: won + lost,
	won,
	lost,
	wonConf: won,
	lostConf: lost,
	wonHome: 0,
	lostHome: 0,
	wonAway: 0,
	lostAway: 0,
	pts: 70 * (won + lost),
	oppPts: 65 * (won + lost),
	stats: COLLEGE_TEAM_STATS.map(
		(key) => (key === "pts" ? 70 : 10) * (won + lost),
	),
	oppStats: COLLEGE_TEAM_STATS.map(
		(key) => (key === "pts" ? 65 : 10) * (won + lost),
	),
	overtimes: 0,
	streak: 0,
	prestige: 50,
	tourneyRoundsWon,
	confTourneyRoundsWon: 0,
});

type Line = Partial<Record<(typeof COLLEGE_BOX_STATS)[number], number>>;

const addPlayer = async (
	pid: number,
	sid: number,
	year0 = SEASON - 1,
	extra: Record<string, unknown> = {},
) => {
	const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
		firstName: "A",
		lastName: `B${pid}`,
	} as any);
	p.pid = pid;
	p.ratings.at(-1).season = SEASON;
	p.school = { sid, year0, ...extra };
	placeCollegePlayer(p, SEASON);
	p.awards = [];
	await idb.cache.players.put(p);
	return p;
};

// A season of gp games of `perGame`: this season's in the cache, earlier
// ones in the database.
const addLine = async (
	pid: number,
	sid: number,
	gp: number,
	perGame: Line,
	season = SEASON,
) => {
	const line: Line = { min: 30, gs: 1, fg: 4, fga: 9, ...perGame };
	const values: Record<string, number> = { gp };
	for (const key of COLLEGE_BOX_STATS) {
		values[key] = (line[key] ?? 0) * gp;
	}
	await putCollegeLine({ pid, sid, season, values });
};

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("startingSeason", SEASON - 7);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("schoolInfoCache", [0, 1, 2, 3].map(school) as any);
	g.setWithoutSavingToDB("collegeConfs", [
		{ cid: 0, name: "East Conference", abbrev: "E", tier: 1 },
		{ cid: 1, name: "West Conference", abbrev: "W", tier: 1 },
	] as any);
	await resetCache({});
	for (const sid of [0, 1, 2, 3]) {
		await idb.cache.schools.put(school(sid));
	}
	await putLegacySchoolSeason(schoolSeason(0, 28, 2, SEASON, 6));
	await putLegacySchoolSeason(schoolSeason(1, 15, 15, SEASON, 5));
	await putLegacySchoolSeason(schoolSeason(2, 20, 10));
	await putLegacySchoolSeason(schoolSeason(3, 5, 25));
});

const load = (view: any, inputs: Record<string, unknown>) =>
	view.load({
		inputs,
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});

// Two players at S1 and S2 this season, the one at S2 watched.
const addTwo = async () => {
	await addPlayer(1, 1);
	await addLine(1, 1, 20, { pts: 20 });
	const watched = await addPlayer(2, 2);
	watched.watch = 1;
	await idb.cache.players.put(watched);
	await addLine(2, 2, 20, { pts: 12 });
};

test("Player Stats: college_watch shows only the watched players' college lines", async () => {
	await addTwo();

	const inputs = playerStats.processInputs!({
		team: "college_watch",
		season: String(SEASON),
		statType: "perGame",
	} as any);
	assert.isTrue(inputs.college);
	assert.strictEqual(inputs.team, "watch");

	const out = await load(playerStats, inputs);
	assert.isTrue(out.college);
	assert.strictEqual(out.team, "watch");
	assert.deepEqual(
		out.players.map((p: any) => p.pid),
		[2],
	);

	// Every school: both.
	const all = await load(
		playerStats,
		playerStats.processInputs!({
			team: "college",
			season: String(SEASON),
			statType: "perGame",
		} as any),
	);
	assert.deepEqual(all.players.map((p: any) => p.pid).sort(), [1, 2]);

	// Career Totals too.
	const career = await load(
		playerStats,
		playerStats.processInputs!({
			team: "college_watch",
			season: "career",
			statType: "totals",
		} as any),
	);
	assert.deepEqual(
		career.players.map((p: any) => p.pid),
		[2],
	);
});

test("Player Ratings: college_watch is a college page of the watched players", async () => {
	await addTwo();
	const inputs = playerRatings.processInputs!({
		team: "college_watch",
		season: String(SEASON),
	} as any);
	assert.strictEqual(inputs.team, "college_watch");
	const out = await load(playerRatings, inputs);
	assert.isTrue(out.college);
	assert.deepEqual(
		out.players.map((p: any) => p.pid),
		[2],
	);

	// Without the college level, it isn't a team.
	g.setWithoutSavingToDB("collegeLevel", false);
	assert.strictEqual(
		playerRatings.processInputs!({
			team: "college_watch",
			season: String(SEASON),
		} as any).team,
		"all",
	);
});

test("Transactions and News: college_watch is the college moves of watched players", async () => {
	await addTwo();
	const event = (eid: number, type: string, pid: number, sid: number) => ({
		eid,
		type,
		text: `event ${eid}`,
		pids: [pid],
		tids: [100000 + sid],
		season: SEASON,
		score: 20,
	});
	await idb.cache.events.put(event(1, "collegeSigned", 1, 1) as any);
	await idb.cache.events.put(event(2, "collegeSigned", 2, 2) as any);
	// A pro move of the watched player: not on the college side.
	await idb.cache.events.put({
		...event(3, "trade", 2, 0),
		tids: [0],
	} as any);

	const tx = await load(
		transactions,
		transactions.processInputs!({
			team: "college_watch",
			season: String(SEASON),
		} as any),
	);
	assert.isTrue(tx.college);
	assert.deepEqual(
		tx.events.map((e: any) => e.eid),
		[2],
	);

	const newsInputs = news.processInputs!({
		team: "college_watch",
		season: String(SEASON),
		level: "all",
	} as any);
	assert.strictEqual(newsInputs.team, "college_watch");
	const feed = await load(news, newsInputs);
	assert.deepEqual(
		feed.events.map((e: any) => e.eid),
		[2],
	);
});
