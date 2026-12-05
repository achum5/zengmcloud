import {
	type LegacyCollegeGame,
	proGameOfLegacy,
} from "../../common/collegeBox.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../common/constants.ts";
import { schoolTid } from "../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	type SchoolSeason,
} from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import { schoolSeasonRid } from "../core/collegeLevel/season.ts";
import { newCollegeStatsRow } from "../core/collegeLevel/sim.ts";
import { getPlayers } from "./playerRatings.ts";
import injuries from "./injuries.ts";
import {
	collegePowerRankings,
	schoolLastTens,
} from "./collegePowerRankings.ts";
import { collegeLeagueFinances } from "./collegeFinances.ts";

// The college level on the Player Ratings, Injuries, Power Rankings and
// League Finances pages.

const SEASON = 2026;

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

const school = (sid: number, prestige = 50) => ({
	sid,
	cid: sid < 2 ? 0 : 1,
	region: `Region${sid}`,
	name: `Name${sid}`,
	abbrev: `S${sid}`,
	colors: ["#000000", "#ffffff", "#000000"] as [string, string, string],
	state: "NY",
	prestige,
	facilities: 50,
	pop: 1.5,
	stadiumCapacity: 10000,
});

const schoolSeason = (
	sid: number,
	won: number,
	lost: number,
	pts: number,
	oppPts: number,
): SchoolSeason => ({
	rid: schoolSeasonRid(SEASON, sid),
	sid,
	season: SEASON,
	cid: sid < 2 ? 0 : 1,
	gp: won + lost,
	won,
	lost,
	wonConf: 0,
	lostConf: 0,
	wonHome: 0,
	lostHome: 0,
	wonAway: 0,
	lostAway: 0,
	pts,
	oppPts,
	streak: 0,
	prestige: 50,
	tourneyRoundsWon: -1,
	confTourneyRoundsWon: 0,
});

// A player at a school who scored pts a game over gp games.
const addPlayer = async (
	pid: number,
	sid: number,
	gp: number,
	pts: number,
	year0 = SEASON - 1,
) => {
	const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
		firstName: "A",
		lastName: `B${pid}`,
	} as any);
	p.pid = pid;
	p.ratings.at(-1).season = SEASON;
	p.school = { sid, year0, nil: 100 * pid };
	await idb.cache.players.put(p);
	if (gp > 0) {
		const row = newCollegeStatsRow(SEASON, pid, sid);
		row.gp = gp;
		for (const [i, key] of COLLEGE_BOX_STATS.entries()) {
			row.stats[i] = key === "pts" ? pts * gp : key === "min" ? 30 * gp : 0;
		}
		await idb.cache.collegeStats.put(row);
	}
	return p;
};

const gameLegacy = (
	gid: number,
	day: number,
	winSid: number,
	loseSid: number,
): LegacyCollegeGame => ({
	gid,
	season: SEASON,
	day,
	kind: "reg",
	overtimes: 0,
	teams: [
		{ sid: winSid, pts: 70, ptsQtrs: [], stats: [] },
		{ sid: loseSid, pts: 60, ptsQtrs: [], stats: [] },
	],
	won: { sid: winSid, pts: 70 },
	lost: { sid: loseSid, pts: 60 },
});
const game = (...args: Parameters<typeof gameLegacy>) =>
	proGameOfLegacy(gameLegacy(...args));

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("collegeConfs", [
		{ cid: 0, name: "East Conference", abbrev: "E", tier: 1 },
		{ cid: 1, name: "West Conference", abbrev: "W", tier: 2 },
	] as any);
	await resetCache({});
	for (const sid of [0, 1, 2]) {
		await idb.cache.schools.put(school(sid, 30 + 20 * sid));
	}
});

test("player ratings: every school's players or one school's, with the school as their team", async () => {
	await addPlayer(1, 0, 10, 20);
	await addPlayer(2, 1, 10, 8);
	// Next season's signee: not on the roster yet.
	await addPlayer(3, 1, 0, 0, SEASON + 1);

	const all = await getPlayers(SEASON, "college", [], ["hgt"], ["gp", "pts"]);
	assert.deepStrictEqual(all.map((p) => p.pid).sort(), [1, 2]);
	const p1 = all.find((p) => p.pid === 1)!;
	assert.strictEqual(p1.tid, schoolTid(0));
	assert.strictEqual(p1.stats.abbrev, "S0");
	assert.strictEqual(p1.stats.tid, schoolTid(0));
	assert.strictEqual(p1.stats.gp, 10);
	assert.strictEqual((p1.stats as any).pts, 20);
	assert.strictEqual(typeof p1.ratings.hgt, "number");
	assert.strictEqual((p1 as any).classLabel, "SO");

	const one = await getPlayers(SEASON, schoolTid(1), [], [], ["gp"]);
	assert.deepStrictEqual(
		one.map((p) => p.pid),
		[2],
	);
});

test("injuries: hurt college players, and whether they play through it", async () => {
	const p1 = await addPlayer(1, 0, 10, 20);
	p1.injury = { type: "Sprained Ankle", gamesRemaining: 2 };
	p1.injuries = [{ season: SEASON, games: 2, type: "Sprained Ankle" }];
	await idb.cache.players.put(p1);
	const p2 = await addPlayer(2, 1, 10, 8);
	p2.injury = { type: "Torn ACL", gamesRemaining: 40 };
	p2.injuries = [{ season: SEASON, games: 40, type: "Torn ACL" }];
	await idb.cache.players.put(p2);
	await addPlayer(3, 1, 10, 8);

	const out: any = await injuries.load({
		inputs: { season: "current", team: "college" },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {},
	} as any);
	assert.strictEqual(out.college, true);
	assert.deepStrictEqual(
		out.injuries.map((p: any) => [p.pid, p.games, p.stats.abbrev]).sort(),
		[
			[1, 2, "S0"],
			[2, 40, "S1"],
		],
	);
	assert.strictEqual(
		out.injuries.find((p: any) => p.pid === 2).playingThrough,
		false,
	);
});

test("power rankings: results lead, last ten from the box score indexes in day order", async () => {
	await idb.cache.schoolSeasons.put(schoolSeason(0, 3, 1, 280, 240));
	await idb.cache.schoolSeasons.put(schoolSeason(1, 1, 3, 240, 280));
	await idb.cache.schoolSeasons.put(schoolSeason(2, 0, 0, 0, 0));
	for (let pid = 1; pid <= 8; pid++) {
		await addPlayer(pid, pid <= 4 ? 0 : 1, 4, 10);
	}
	// Played out of gid order: day decides.
	await idb.league.put("collegeGames", game(5, 30, 1, 0));
	await idb.league.put("collegeGames", game(6, 10, 0, 1));
	await idb.league.put("collegeGames", game(7, 20, 0, 1));
	// Not flushed yet.
	await idb.cache.collegeGames.put(game(8, 40, 0, 1));

	const lastTens = await schoolLastTens(SEASON);
	assert.strictEqual(lastTens.get(0), "3-1");
	assert.strictEqual(lastTens.get(1), "1-3");

	const out = await collegePowerRankings(SEASON);
	assert.strictEqual(out.college, true);
	assert.deepStrictEqual(
		out.teams.map((t) => t.tid),
		[schoolTid(0), schoolTid(1), schoolTid(2)],
	);
	const top = out.teams[0]!;
	assert.strictEqual(top.powerRankings.rank, 1);
	assert.strictEqual(top.seasonAttrs.lastTen, "3-1");
	assert.strictEqual(top.stats.mov, 10);
	assert.ok(Number.isFinite(top.powerRankings.ovr));
	assert.deepStrictEqual(
		out.confs.map((conf) => conf.name),
		["East Conference", "West Conference"],
	);
});

test("league finances: money in millions, NIL payroll and what's left of the budget", async () => {
	await idb.cache.schoolSeasons.put({
		...schoolSeason(0, 3, 1, 280, 240),
		revenues: { ticket: 1000, media: 2000, donations: 500, tourney: 0 },
		expenses: {
			nil: 1500,
			coaching: 500,
			facilities: 200,
			health: 100,
			scouting: 100,
		},
		cash: 4000,
		att: 20000,
		gpHome: 2,
	});
	await addPlayer(1, 0, 0, 0);
	await addPlayer(2, 0, 0, 0);

	const out = await collegeLeagueFinances(SEASON);
	assert.strictEqual(out.teams.length, 1);
	const t = out.teams[0]!;
	assert.strictEqual(t.tid, schoolTid(0));
	assert.strictEqual(t.seasonAttrs.revenue, 3.5);
	assert.strictEqual(t.seasonAttrs.profit, 1.1);
	assert.strictEqual(t.seasonAttrs.cash, 4);
	assert.strictEqual(t.seasonAttrs.att, 10000);
	// 100 + 200 thousand.
	assert.strictEqual(t.seasonAttrs.payrollOrSalaryPaid, 0.3);
	assert.strictEqual(t.rosterSpots, 13);
	assert.ok(t.nilSpace !== undefined && t.nilSpace > 0);
});
