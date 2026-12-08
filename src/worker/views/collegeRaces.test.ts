import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
	putLegacySchoolSeasonInDb,
} from "../../test/college/schoolSeasons.ts";
import {
	madeUpAdvanced,
	putCollegeLine,
} from "../../test/college/collegeLines.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../common/constants.ts";
import { schoolTid } from "../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	type LegacySchoolSeason,
} from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import { doCollegeAwards } from "../core/collegeLevel/awards.ts";
import awardRaces from "./awardRaces.ts";

// The pro Award Races view, on the college side.
const collegeAwardRaces = (season: number) =>
	(awardRaces as any).load({
		inputs: { season, college: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
import leadersYears from "./leadersYears.ts";
import leadersProgressive from "./leadersProgressive.ts";

// The pro Yearly and Progressive Leaders views, on the college side.
const collegeLeaders =
	(view: any) =>
	({ stat, statType }: { stat: string; statType: string }) =>
		view.load({
			inputs: { college: true, stat, statType, playoffs: "regularSeason" },
			updateEvents: new Set(["firstRun"]),
			prevInputs: undefined,
			prevOutput: {},
			conditions: {} as any,
		});
const collegeLeadersYears = collegeLeaders(leadersYears);
const collegeLeadersProgressive = collegeLeaders(leadersProgressive);
import headToHead from "./headToHead.ts";
import { moveLegacySchoolHeadToHeads } from "../core/collegeLevel/headToHead.ts";
import { getSchoolSeasonsOf } from "../core/collegeLevel/read.ts";

const load = (view: any, inputs: Record<string, unknown>) =>
	view.load({
		inputs,
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
import seasonPreview from "./seasonPreview.ts";
import { schoolInfoCacheOf } from "../../common/college.ts";

// Stage 21's college pages: Award Races, Yearly and Progressive Leaders,
// Head-to-Head and Season Previews.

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

// Schools 0-1 in conference 0, 2-3 in conference 1.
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
	streak: 0,
	prestige: 50,
	tourneyRoundsWon,
	confTourneyRoundsWon: 0,
});

type Line = Partial<Record<(typeof COLLEGE_BOX_STATS)[number], number>>;

// A player whose season was gp games of `perGame`.
const addPlayer = async (
	pid: number,
	sid: number,
	gp: number,
	perGame: Line,
	year0 = SEASON - 1,
	season = SEASON,
) => {
	// (A player seen in an earlier season keeps his lines: they're his.)
	const existing: any = await idb.cache.players.get(pid);
	const p: any =
		existing ??
		player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
			firstName: "A",
			lastName: `B${pid}`,
		} as any);
	p.pid = pid;
	p.ratings.at(-1).season = SEASON;
	// (A ratings row for each college season, as since stage 30.)
	if (!p.ratings.some((row: any) => row.season === season)) {
		p.ratings.unshift({ ...p.ratings[0], season });
		p.ratings.sort((a: any, b: any) => a.season - b.season);
	}
	p.school = { sid, year0: Math.min(year0, existing?.school?.year0 ?? year0) };
	placeCollegePlayer(p, SEASON);
	p.awards = [];
	await idb.cache.players.put(p);
	const line: Line = { min: 30, gs: 1, fg: 4, fga: 9, ...perGame };
	const values: Record<string, number> = { gp };
	for (const key of COLLEGE_BOX_STATS) {
		values[key] = (line[key] ?? 0) * gp;
	}
	Object.assign(values, madeUpAdvanced(values));
	await putCollegeLine({ pid, sid, season, values });
	return p;
};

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
		{ cid: 1, name: "West Conference", abbrev: "W", tier: 1 },
	] as any);
	await resetCache({});
	for (const sid of [0, 1, 2, 3]) {
		await idb.cache.schools.put(school(sid));
	}
	g.setWithoutSavingToDB(
		"schoolInfoCache",
		schoolInfoCacheOf([0, 1, 2, 3].map((sid) => school(sid))),
	);
	await putLegacySchoolSeason(schoolSeason(0, 28, 2, SEASON, 6));
	await putLegacySchoolSeason(schoolSeason(1, 15, 15, SEASON, 5));
	await putLegacySchoolSeason(schoolSeason(2, 20, 10));
	await putLegacySchoolSeason(schoolSeason(3, 5, 25));
});

// Star (1), defender (2), freshman (3), sixth man (4), West's best (5), and
// enough others for All-America teams.
const addSeason = async () => {
	await addPlayer(1, 0, 30, { pts: 24, drb: 6, ast: 5, fg: 9, fga: 16 });
	await addPlayer(2, 0, 30, { pts: 6, drb: 8, blk: 4, stl: 2 });
	await addPlayer(
		3,
		1,
		30,
		{ pts: 18, drb: 5, ast: 3, fg: 7, fga: 13 },
		SEASON,
	);
	await addPlayer(4, 2, 30, { pts: 16, drb: 4, ast: 3, fg: 6, fga: 11, gs: 0 });
	await addPlayer(5, 2, 30, { pts: 20, drb: 5, ast: 4, fg: 8, fga: 15 });
	for (let pid = 6; pid <= 14; pid++) {
		await addPlayer(pid, pid % 4, 30, { pts: 8 + pid / 2, drb: 3 });
	}
};

test("award races: this season's races live, then the voting as it was", async () => {
	await addSeason();
	const live: any = await collegeAwardRaces(SEASON);
	assert.strictEqual(live.college, true);
	const poy = live.awardCandidates.find((a: any) => a.shortName === "POY");
	assert.strictEqual(poy.players[0].pid, 1);
	assert.strictEqual(poy.players[0].currentStats.abbrev, "S0");
	assert.strictEqual(poy.players[0].currentStats.pts, 24);
	assert.deepStrictEqual(poy.stats, ["pts", "trb", "ast", "per", "score"]);
	assert.isAtMost(poy.players.length, 10);
	const dpoy = live.awardCandidates.find((a: any) => a.shortName === "DPOY");
	assert.deepStrictEqual(dpoy.stats, ["trb", "blk", "stl", "dws", "score"]);
	// A team award is a race a team.
	const aa = live.awardCandidates.filter((a: any) => a.shortName === "AA");
	assert.deepStrictEqual(
		aa.map((a: any) => a.rank),
		[1, 2, 3],
	);
	const cpoyWest = live.awardCandidates.find(
		(a: any) => a.shortName === "CPOY" && a.group?.cid === 1,
	);
	assert.strictEqual(cpoyWest.players[0].pid, 5);
	assert.strictEqual(live.confs[1].name, "West Conference");
	assert.strictEqual(live.teams[schoolTid(0)].seasonAttrs.won, 28);

	// Given: the races by the awards as they were given, as the pros'.
	await doCollegeAwards(SEASON);
	const given: any = await collegeAwardRaces(SEASON);
	assert.strictEqual(
		given.awardCandidates.find((a: any) => a.shortName === "POY").players[0]
			.pid,
		1,
	);
	// (Not the tournaments' MVPs: picked from the brackets, not voted.)
	assert.isFalse(given.awardCandidates.some((a: any) => a.shortName === "MOP"));

	// A past season with no games: nobody in any race.
	const none: any = await collegeAwardRaces(SEASON - 1);
	assert.isTrue(none.awardCandidates.every((a: any) => a.players.length === 0));
});

test("yearly and progressive leaders: college seasons and college careers", async () => {
	// (The league, and its college level, began last season: a career
	// qualifies on the seasons there have been, as the pros'.)
	g.setWithoutSavingToDB("startingSeason", SEASON - 1);
	// Last season: 1 scored 10 a game, 40 scored 30 and left.
	await addPlayer(1, 0, 30, { pts: 10 }, SEASON - 2, SEASON - 1);
	await addPlayer(
		40,
		1,
		30,
		{ pts: 30, fg: 12, fga: 20 },
		SEASON - 4,
		SEASON - 1,
	);
	await putLegacySchoolSeasonInDb(schoolSeason(0, 20, 10, SEASON - 1));
	await putLegacySchoolSeasonInDb(schoolSeason(1, 20, 10, SEASON - 1));
	await addSeason();

	const years: any = await collegeLeadersYears({
		stat: "pts",
		statType: "perGame",
	});
	assert.strictEqual(years.college, true);
	assert.deepStrictEqual(
		years.allLeaders.map((row: any) => row.season),
		[SEASON, SEASON - 1],
	);
	assert.strictEqual(years.allLeaders[0].leaders[0].pid, 1);
	assert.strictEqual(years.allLeaders[0].leaders[0].stat, 24);
	assert.strictEqual(years.allLeaders[0].leaders.length, 10);
	assert.strictEqual(years.allLeaders[1].leaders[0].pid, 40);
	// (Every board: college lines have their advanced stats.)
	assert.ok(years.stats.includes("per"));
	assert.ok(years.stats.includes("ws"));

	const prog: any = await collegeLeadersProgressive({
		stat: "pts",
		statType: "totals",
	});
	const [last, now] = prog.allLeaders;
	assert.strictEqual(last.season, SEASON - 1);
	assert.strictEqual(last.yearByYear.pid, 40);
	assert.strictEqual(last.career.pid, 40);
	// 1's two seasons (300 + 720) pass 40's 900 for the career lead; 40,
	// done, is no longer active.
	assert.strictEqual(now.yearByYear.pid, 1);
	assert.strictEqual(now.yearByYear.stat, 720);
	assert.strictEqual(now.career.pid, 1);
	assert.strictEqual(now.career.stat, 1020);
	assert.strictEqual(now.active.pid, 1);
	assert.strictEqual(now.singleSeason.pid, 40);
	assert.strictEqual(now.singleSeason.stat, 900);
	assert.strictEqual(now.yearByYear.count, 1);
});

test("head-to-head: a school's records on the pro view, title games", async () => {
	// Kept on the season rows by an older build, moved to headToHeads.
	const ss0 = schoolSeason(0, 28, 2, SEASON, 6);
	ss0.h2h = { 1: [2, 0, 150, 140], 2: [1, 1, 140, 141] };
	ss0.h2hPost = { 1: [1, 0, 80, 70] };
	await putLegacySchoolSeason(ss0);
	const ss1 = schoolSeason(1, 20, 10, SEASON, 5);
	ss1.h2h = { 0: [0, 2, 140, 150] };
	ss1.h2hPost = { 0: [0, 1, 70, 80] };
	await putLegacySchoolSeason(ss1);
	const last0 = schoolSeason(0, 1, 1, SEASON - 1);
	last0.h2h = { 1: [1, 0, 70, 60] };
	last0.h2hPost = { 1: [0, 1, 60, 70] };
	await putLegacySchoolSeasonInDb(last0);
	await moveLegacySchoolHeadToHeads();
	assert.isUndefined(
		((await getSchoolSeasonsOf(0)).find((row) => row.season === SEASON) as any)
			.h2h,
	);

	const now: any = await load(headToHead, {
		season: SEASON,
		tid: schoolTid(0),
		type: "combined",
	});
	assert.strictEqual(now.college, true);
	const vs1 = now.teams.find((t: any) => t.tid === schoolTid(1));
	assert.strictEqual(vs1.won, 3);
	assert.strictEqual(vs1.lost, 0);
	assert.strictEqual(vs1.seriesWon, 1);
	// The national title game: 0 won (6 rounds), 1 lost it (5).
	assert.strictEqual(vs1.finalsWon, 1);
	assert.strictEqual(vs1.seasonAttrs.abbrev, "S1");
	assert.strictEqual(now.totals.won, 4);
	assert.strictEqual(now.totals.lost, 1);

	const regular: any = await load(headToHead, {
		season: SEASON,
		tid: schoolTid(0),
		type: "regularSeason",
	});
	assert.strictEqual(
		regular.teams.find((t: any) => t.tid === schoolTid(1)).won,
		2,
	);

	const all: any = await load(headToHead, {
		season: "all",
		tid: schoolTid(0),
		type: "combined",
	});
	const allVs1 = all.teams.find((t: any) => t.tid === schoolTid(1));
	assert.strictEqual(allVs1.won, 4);
	assert.strictEqual(allVs1.lost, 1);
	assert.strictEqual(allVs1.seriesLost, 1);
});

test("season preview: top players, freshmen with stars, transfers, schools", async () => {
	// Last season: 1 at the same school, 5 at school 0 (a transfer).
	await addPlayer(1, 0, 30, { pts: 10 }, SEASON - 2, SEASON - 1);
	await addPlayer(5, 0, 30, { pts: 10 }, SEASON - 2, SEASON - 1);
	await addSeason();
	const freshman = (await idb.cache.players.get(3))!;
	freshman.school = { sid: 1, year0: SEASON, stars: 5 };
	placeCollegePlayer(freshman, SEASON);
	await idb.cache.players.put(freshman);
	const best = (await idb.cache.players.get(1))!;
	best.ratings.at(-1)!.ovr = 99;
	await idb.cache.players.put(best);

	const out: any = await load(seasonPreview, { season: SEASON, college: true });
	assert.strictEqual(out.college, true);
	assert.strictEqual(out.playersTop[0].pid, 1);
	assert.strictEqual(out.playersTop[0].abbrev, "S0");
	assert.strictEqual(out.playersTop[0].tid, schoolTid(0));
	assert.deepStrictEqual(
		out.playersTopRookies.map((p: any) => p.pid),
		[3],
	);
	assert.strictEqual(out.playersTopRookies[0].collegeStars, 5);
	const transfer = out.playersNewTeam.find((p: any) => p.pid === 5);
	assert.strictEqual(transfer.prevAbbrev, "S0");
	assert.strictEqual(transfer.abbrev, "S2");
	assert.ok(!out.playersNewTeam.some((p: any) => p.pid === 1));
	assert.strictEqual(out.teamsTop.length, 4);
	assert.strictEqual(out.teamsTop[0].tid, schoolTid(0));
	assert.strictEqual(out.teamsTop[0].players[0].pid, 1);
});
