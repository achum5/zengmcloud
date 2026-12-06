import {
	legacyRid,
	putLegacySchoolSeason,
	putLegacySchoolSeasonInDb,
} from "../../test/college/schoolSeasons.ts";
import {
	type LegacyCollegeGame,
	proGameOfLegacy,
} from "../../common/collegeBox.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import {
	COLLEGE_TEAM_STATS,
	type CollegeGame,
	type LegacySchoolSeason,
} from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { createdPlayerYear0, schoolTid } from "../../common/college.ts";
import rivalry from "./rivalry.ts";
import { moveLegacySchoolHeadToHeads } from "../core/collegeLevel/headToHead.ts";
import { moveLegacyCollegeTournaments } from "../core/collegeLevel/playoffSeries.ts";
import { collegePlayoffRows } from "../../common/collegePlayoffSeries.ts";
import { renameSeasonTournaments } from "../core/collegeLevel/postseason.ts";

// The pro Rivalry view, for two schools.
const collegeRivalry = async (tid: number, opp: number): Promise<any> =>
	(rivalry as any).load({
		inputs: { tid, opp },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});

// College stage 36: the two-schools page (the pro Rivalry page), and the
// class a player made in Create A Player at a school starts in.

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
	g.setWithoutSavingToDB("collegeTourneyName", "");
	g.setWithoutSavingToDB("collegePostseason", undefined as any);
});

const gameLegacy = (
	gid: number,
	season: number,
	day: number,
	home: number,
	away: number,
	homePts: number,
	awayPts: number,
	kind: CollegeGame["kind"] = "conf",
): LegacyCollegeGame => {
	const team = (sid: number, pts: number) => ({
		sid,
		pts,
		ptsQtrs: [pts / 2, pts / 2],
		stats: COLLEGE_TEAM_STATS.map(() => 0),
	});
	const homeWon = homePts > awayPts;
	return {
		gid,
		season,
		day,
		kind,
		overtimes: 0,
		teams: [team(home, homePts), team(away, awayPts)],
		won: homeWon ? { sid: home, pts: homePts } : { sid: away, pts: awayPts },
		lost: homeWon ? { sid: away, pts: awayPts } : { sid: home, pts: homePts },
	};
};
const game = (...args: Parameters<typeof gameLegacy>) =>
	proGameOfLegacy(gameLegacy(...args));

test("two schools' page: seasons, a national tournament meeting, latest games", async () => {
	// Last season: met twice (1-1) and in the national tournament's first
	// round, a 1 seed against a 16 in the same region (no box scores kept).
	const last0 = schoolSeason(0, 25, 5, SEASON - 1, 2);
	last0.h2h = { 1: [1, 1, 150, 140] };
	last0.h2hPost = { 1: [1, 0, 80, 60] };
	last0.seed = 1;
	last0.tourneyRegion = 0;
	const last1 = schoolSeason(1, 18, 14, SEASON - 1, 0);
	last1.h2h = { 0: [1, 1, 140, 150] };
	last1.h2hPost = { 0: [0, 1, 60, 80] };
	last1.seed = 16;
	last1.tourneyRegion = 0;
	// This season: school 1 won their one game so far.
	const now0 = schoolSeason(0, 10, 2);
	now0.h2h = { 1: [0, 1, 70, 75] };
	now0.h2hPost = {};
	const now1 = schoolSeason(1, 8, 4);
	now1.h2h = { 0: [1, 0, 75, 70] };
	now1.h2hPost = {};
	// (Past seasons are read from the database.)
	await putLegacySchoolSeasonInDb(last0);
	await putLegacySchoolSeasonInDb(last1);
	await putLegacySchoolSeason(now0);
	await putLegacySchoolSeason(now1);
	// The rest of last season's field (64, no opening round), none of them
	// past the first round.
	let sid = 4;
	for (let region = 0; region < 4; region++) {
		for (let seed = 1; seed <= 16; seed++) {
			if (region === 0 && (seed === 1 || seed === 16)) {
				continue;
			}
			const ss = schoolSeason(sid, 15, 15, SEASON - 1, 0);
			ss.seed = seed;
			ss.tourneyRegion = region;
			await putLegacySchoolSeasonInDb(ss);
			sid += 1;
		}
	}
	// School 2 never played school 0.
	await putLegacySchoolSeason(schoolSeason(2, 20, 10));
	await idb.cache.games.put(game(10_000_005, SEASON, 12, 1, 0, 75, 70));
	await idb.cache.games.put(game(10_000_009, SEASON, 3, 0, 2, 80, 50));
	// (Kept on the season rows by an older build: moved to headToHeads, and
	// the bracket put back together as a playoffSeries row.)
	await moveLegacySchoolHeadToHeads();
	await moveLegacyCollegeTournaments();

	const data = await collegeRivalry(schoolTid(0), schoolTid(1));
	assert.strictEqual(data.college, true);
	assert.deepStrictEqual(
		data.teams.map((t: any) => t.abbrev),
		["S0", "S1"],
	);
	assert.deepStrictEqual(
		data.seasons.map((s: any) => [s.season, s.won, s.lost, s.playoffs?.label]),
		[
			[SEASON, 0, 1, undefined],
			[SEASON - 1, 1, 1, "National Tournament, First Round"],
		],
	);
	assert.strictEqual(data.meetings.length, 1);
	const meeting = data.meetings[0]!;
	assert.strictEqual(meeting.season, SEASON - 1);
	assert.strictEqual(meeting.winnerTid, schoolTid(0));
	assert.deepStrictEqual([meeting.won, meeting.lost], [1, 0]);
	// (No box score kept: no score, no game to open.)
	assert.strictEqual(meeting.pts, undefined);
	assert.strictEqual(meeting.gid, undefined);
	// Only their own games, home first.
	assert.deepStrictEqual(
		data.recent.map((r: any) => [r.gid, r.playoffs, r.teams[0].tid]),
		[[10_000_005, false, schoolTid(1)]],
	);

	// From the other side, the same, turned around.
	const other = await collegeRivalry(schoolTid(1), schoolTid(0));
	assert.deepStrictEqual(
		other.seasons.map((s: any) => [s.season, s.won, s.lost]),
		[
			[SEASON, 1, 0],
			[SEASON - 1, 1, 1],
		],
	);
	assert.deepStrictEqual(
		[other.meetings[0]!.won, other.meetings[0]!.lost],
		[0, 1],
	);

	// Two schools that never met: nothing.
	const never = await collegeRivalry(schoolTid(0), schoolTid(3));
	assert.strictEqual(never.seasons.length, 0);
	assert.strictEqual(never.meetings.length, 0);
});

test("a meeting in this season's bracket has its score and box score", async () => {
	const ss0 = schoolSeason(0, 25, 6, SEASON, 0);
	ss0.h2h = {};
	ss0.h2hPost = { 1: [0, 1, 66, 70] };
	const ss1 = schoolSeason(1, 22, 9, SEASON, 1);
	ss1.h2h = {};
	ss1.h2hPost = { 0: [1, 0, 70, 66] };
	await putLegacySchoolSeason(ss0);
	await putLegacySchoolSeason(ss1);
	await idb.cache.games.put(
		game(10_000_100, SEASON, 60, 0, 1, 66, 70, "confTourney"),
	);
	await moveLegacySchoolHeadToHeads();
	// (A tournament as a row, as the college level plays it.)
	const rows = collegePlayoffRows(
		{
			season: SEASON,
			nextGid: 0,
			brackets: [
				{
					id: "conf-0",
					kind: "confTourney",
					name: "East Conference Tournament",
					cid: 0,
					rounds: [
						[
							{
								slots: [
									{ sid: 0, seed: 1 },
									{ sid: 1, seed: 2 },
								],
								day: 60,
								gid: 10_000_100,
								winner: 1,
								pts: [66, 70],
							},
						],
					],
					champion: 1,
				},
			],
		} as any,
		() => 0,
	);
	for (const row of rows) {
		await idb.cache.playoffSeries.put(row);
	}

	const data = await collegeRivalry(schoolTid(0), schoolTid(1));
	assert.deepStrictEqual(
		data.meetings.map((m: any) => [
			m.label,
			m.winnerTid,
			m.pts,
			m.gid,
			m.finals,
		]),
		[
			[
				"East Conference Tournament, Championship",
				schoolTid(1),
				[66, 70],
				10_000_100,
				false,
			],
		],
	);
	assert.strictEqual(data.seasons[0]!.playoffs?.winnerTid, schoolTid(1));
	assert.deepStrictEqual(
		data.recent.map((r: any) => [r.gid, r.playoffs]),
		[[10_000_100, true]],
	);
});

test("Create A Player at a school: his class from his age", () => {
	// During the season: 19 a freshman, 21 a junior, 25 a fifth-year.
	assert.strictEqual(createdPlayerYear0(SEASON - 19, SEASON, false), SEASON);
	assert.strictEqual(
		createdPlayerYear0(SEASON - 21, SEASON, false),
		SEASON - 2,
	);
	assert.strictEqual(
		createdPlayerYear0(SEASON - 25, SEASON, false),
		SEASON - 4,
	);
	// Younger: still a freshman.
	assert.strictEqual(createdPlayerYear0(SEASON - 17, SEASON, false), SEASON);
	// After the season: counted from next season's age.
	assert.strictEqual(createdPlayerYear0(SEASON - 18, SEASON, true), SEASON + 1);
	assert.strictEqual(createdPlayerYear0(SEASON - 19, SEASON, true), SEASON);
});

test("a School Info file put on mid-season renames this season's tournaments", async () => {
	const game4 = (sids: number[], gid: number) => [
		[
			{ slots: [{ sid: sids[0] }, { sid: sids[1] }], day: 30, gid },
			{ slots: [{ sid: sids[2] }, { sid: sids[3] }], day: 30, gid: gid + 1 },
		],
		[],
	];
	const rows = collegePlayoffRows(
		{
			season: SEASON,
			nextGid: 0,
			brackets: [
				{
					id: "conf-0",
					kind: "confTourney",
					name: "East Conference Tournament",
					cid: 0,
					rounds: game4([0, 1, 2, 3], 1),
				},
				{
					id: "event-0",
					kind: "event",
					name: "Harbor Lights Classic",
					rounds: game4([0, 1, 2, 3], 11),
				},
				{
					id: "event-1",
					kind: "event",
					name: "Coral Bay Invitational",
					rounds: game4([0, 1, 2, 3], 21),
				},
			],
		} as any,
		() => 0,
	);
	for (const row of rows) {
		await idb.cache.playoffSeries.put(row);
	}
	g.setWithoutSavingToDB("collegeConfs", [
		{
			cid: 0,
			name: "East Conference",
			abbrev: "E",
			tier: 1,
			tourney: "East Classic",
		},
		{ cid: 1, name: "West Conference", abbrev: "W", tier: 1 },
	] as any);
	g.setWithoutSavingToDB("collegeTourneyNames", {
		events: [
			{ name: "Big Eight", size: 8 },
			{ name: "First Four-Team", size: 4 },
			{ name: "Second Four-Team", size: 4 },
		],
	});
	await renameSeasonTournaments(SEASON);
	const names = (await idb.cache.playoffSeries.getAll())
		.sort((a, b) => a.season - b.season)
		.map((row: any) => row.college.name);
	assert.deepStrictEqual(names, [
		"East Classic",
		"First Four-Team",
		"Second Four-Team",
	]);
	g.setWithoutSavingToDB("collegeTourneyNames", undefined);
});
