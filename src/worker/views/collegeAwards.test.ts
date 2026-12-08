import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import { collegePlayoffKey } from "../../common/collegePlayoffSeries.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import {
	madeUpAdvanced,
	putCollegeLine,
} from "../../test/college/collegeLines.ts";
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
import { addCollegeMop, doCollegeAwards } from "../core/collegeLevel/awards.ts";
import history from "./history.ts";
import historyAll from "./historyAll.ts";
import awardsRecords from "./awardsRecords.ts";
import teamRecords from "./teamRecords.ts";

// The college season's awards (collegeLevel/awards.ts) and the pro history
// pages on the college side: Season Summary, League History, Awards Records,
// Team Records.

const loadView = async (view: any, params: Record<string, unknown>) =>
	await view.load({
		inputs: view.processInputs({ ...params, type: "college" }),
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
const collegeSeasonSummary = (season: number) => loadView(history, { season });
const collegeHistoryAll = () => loadView(historyAll, {});
const collegeAwardsRecords = (awardType: string) =>
	loadView(awardsRecords, { awardType });
const collegeTeamRecords = (byType: string, filter: string) =>
	loadView(teamRecords, { byType, filter });

// The national title game is played (its last round, as League History
// reads a pro final).
const seasonOver = () =>
	idb.cache.playoffSeries.put({
		season: collegePlayoffKey(SEASON, 0),
		currentRound: 0,
		series: [
			[
				{
					home: { tid: schoolTid(0), cid: 0, seed: 1, won: 1 },
					away: { tid: schoolTid(1), cid: 0, seed: 2, won: 0 },
				},
			],
		],
		college: {
			season: SEASON,
			kind: "ncaa",
			name: "National Tournament",
			champion: schoolTid(0),
		},
	});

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
) => {
	const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
		firstName: "A",
		lastName: `B${pid}`,
	} as any);
	p.pid = pid;
	p.ratings.at(-1).season = SEASON;
	p.school = { sid, year0 };
	placeCollegePlayer(p, SEASON);
	p.awards = [];
	await idb.cache.players.put(p);
	const line: Line = { min: 30, gs: 1, fg: 4, fga: 9, ...perGame };
	const values: Record<string, number> = { gp };
	for (const key of COLLEGE_BOX_STATS) {
		values[key] = (line[key] ?? 0) * gp;
	}
	Object.assign(values, madeUpAdvanced(values));
	await putCollegeLine({ pid, sid, season: SEASON, values });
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
	await putLegacySchoolSeason(schoolSeason(0, 28, 2, SEASON, 6));
	await putLegacySchoolSeason(schoolSeason(1, 15, 15, SEASON, 5));
	await putLegacySchoolSeason(schoolSeason(2, 20, 10));
	await putLegacySchoolSeason(schoolSeason(3, 5, 25));
});

// Star (1), defender (2), freshman (3), sixth man (4), West's best (5), and
// enough others for two All-America teams' worth.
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
	// Played too few of his school's games to count.
	await addPlayer(20, 3, 5, { pts: 40, drb: 10, fg: 16, fga: 20 });
};

const awardOf = (row: any, shortName: string, cid?: number) =>
	row.awards.find(
		(a: any) =>
			a.shortName === shortName &&
			(cid === undefined ? !a.group : a.group?.cid === cid),
	);

test("awards: BBGM's set under college names, each conference's, and on the winners' lists", async () => {
	await addSeason();
	await doCollegeAwards(SEASON);
	const row = (await idb.merged.awards.getCollege(SEASON))!;

	assert.strictEqual(awardOf(row, "POY").winner[0].pid, 1);
	assert.strictEqual(awardOf(row, "POY").winner[0].tid, schoolTid(0));
	assert.strictEqual(awardOf(row, "DPOY").winner[0].pid, 2);
	assert.strictEqual(awardOf(row, "FOY").winner[0].pid, 3);
	assert.strictEqual(awardOf(row, "SMOY").winner[0].pid, 4);
	assert.strictEqual(awardOf(row, "CPOY", 0).winner[0].pid, 1);
	assert.strictEqual(awardOf(row, "CPOY", 1).winner[0].pid, 5);
	const aa = awardOf(row, "AA");
	assert.strictEqual(aa.numTeams, 3);
	assert.strictEqual(aa.winner[0].length, 5);
	assert.strictEqual(aa.winner[0][0].pid, 1);
	// (Five games of 30 aren't a first team's season.)
	assert.ok(!aa.winner[0].some((p: any) => p.pid === 20));
	assert.strictEqual(awardOf(row, "ALC", 1).winner[0].length, 5);
	assert.strictEqual(row.bestRecord, schoolTid(0));
	assert.strictEqual(row.bestRecordConfs[1], schoolTid(2));
	// Voted by BBGM's formulas (defaultGameAttributes.ts).
	assert.include(awardOf(row, "POY").formula, "ewa / 22");

	const p1 = await idb.cache.players.get(1);
	const types = p1!.awards.map((a: any) => a.type);
	assert.ok(types.includes("College Player of the Year"));
	assert.ok(types.includes("First Team All-America"));
	assert.ok(types.includes("E Player of the Year"));
	assert.ok(types.includes("All-E Team"));

	// Once a season.
	await doCollegeAwards(SEASON);
	assert.strictEqual(
		(await idb.cache.players.get(1))!.awards.length,
		p1!.awards.length,
	);
});

test("awards: the title game's MOP joins the season's awards", async () => {
	await addSeason();
	await doCollegeAwards(SEASON);
	await addCollegeMop(SEASON, {
		pid: 2,
		sid: 0,
		score: 50,
		pts: 15,
		trb: 9,
		ast: 2,
	});
	const row = (await idb.merged.awards.getCollege(SEASON))!;
	const mop = awardOf(row, "MOP");
	assert.strictEqual(mop.statRange, -1);
	assert.strictEqual(mop.winner[0].pid, 2);
	assert.ok(awardOf(row, "POY"));
});

test("season summary: champion, national awards, conferences' awards named for them", async () => {
	await addSeason();
	await doCollegeAwards(SEASON);
	await addCollegeMop(SEASON, {
		pid: 1,
		sid: 0,
		score: 50,
		pts: 30,
		trb: 6,
		ast: 5,
	});

	// A player whose college career ended this season: on its Departures,
	// where the pros list retired players.
	const leaver = (await idb.cache.players.get(2))!;
	leaver.school = { ...leaver.school!, exit: "draft" };
	leaver.tid = PLAYER.UNDRAFTED;
	await idb.cache.players.put(leaver);

	await seasonOver();
	const out: any = await collegeSeasonSummary(SEASON);
	assert.strictEqual(out.college, true);
	assert.deepStrictEqual(
		out.retiredPlayers.map((p: any) => p.pid),
		[2],
	);
	assert.strictEqual(out.retiredPlayers[0].t.tid, schoolTid(0));
	assert.strictEqual(out.invalidSeason, false);
	assert.strictEqual(out.champ.tid, schoolTid(0));
	assert.strictEqual(out.champ.seasonAttrs.abbrev, "S0");
	const names = out.awards.individualAwards.map((a: any) => a.name.trim());
	assert.deepStrictEqual(names.slice(0, 5), [
		"Player of the Year",
		"Defensive Player of the Year",
		"Freshman of the Year",
		"Sixth Man of the Year",
		"Most Improved Player",
	]);
	assert.ok(names.includes("E Player of the Year"));
	assert.strictEqual(
		out.awards.individualAwardsPlayoffs[0].name,
		"Most Outstanding Player",
	);
	const poy = out.awards.individualAwards[0].winner;
	assert.strictEqual(poy.name, "A B1");
	assert.strictEqual(poy.stats.abbrev, "S0");
	assert.strictEqual(poy.stats.pts, 24);
	assert.ok(
		out.awards.teamAwards.some((a: any) => a.name === "W All-Conference"),
	);
	assert.strictEqual(out.confs[1].name, "West Conference");
	assert.strictEqual(out.awards.bestRecordConfs.get(0).tid, schoolTid(0));

	assert.strictEqual(
		(await collegeSeasonSummary(SEASON - 1)).invalidSeason,
		true,
	);
});

test("league history, awards records, team records", async () => {
	await addSeason();
	await doCollegeAwards(SEASON);
	await seasonOver();

	const history: any = await collegeHistoryAll();
	assert.strictEqual(history.seasons[0].season, SEASON);
	assert.strictEqual(history.seasons[0].champ.tid, schoolTid(0));
	assert.strictEqual(history.seasons[0].runnerUp.tid, schoolTid(1));
	assert.deepStrictEqual(
		history.awards.map((a: any) => a.shortName),
		["POY", "DPOY", "FOY", "SMOY"],
	);

	const champs = await collegeAwardsRecords("champion");
	assert.deepStrictEqual(
		champs.awardsRecords
			.map((p: any) => p.pid)
			.sort((a: number, b: number) => a - b),
		[1, 2, 8, 12],
	);
	const firstTeam = await collegeAwardsRecords("AA~1");
	assert.strictEqual(firstTeam.awardsRecords.length, 5);
	assert.ok(
		firstTeam.awardTypeOptions.some(
			(o: any) => o.label === "1st Team All-America",
		),
	);
	const cpoy = await collegeAwardsRecords("CPOY");
	assert.deepStrictEqual(
		cpoy.awardsRecords.map((p: any) => p.pid).sort(),
		[1, 5],
	);

	const byTeam = await collegeTeamRecords("by_team", "all");
	const s0 = byTeam.teams.find((t: any) => t.tid === schoolTid(0))!;
	assert.strictEqual(s0.titles, 1);
	assert.strictEqual(s0.finals, 1);
	assert.strictEqual(s0.playoffs, 1);
	assert.strictEqual(s0.custom.POY, 1);
	assert.strictEqual(s0.bestRecord, 1);
	const byConf = await collegeTeamRecords("by_conf", "all");
	assert.deepStrictEqual(
		byConf.teams.map((t: any) => [t.name, t.titles, t.finals]),
		[
			["East Conference", 1, 2],
			["West Conference", 0, 0],
		],
	);
});
