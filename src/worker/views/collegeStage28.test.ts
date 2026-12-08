import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { putCollegeLine } from "../../test/college/collegeLines.ts";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../common/constants.ts";
import { schoolTid } from "../../common/college.ts";
import { collegePlayoffKey } from "../../common/collegePlayoffSeries.ts";
import { helpers } from "../util/index.ts";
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
import leagueDashboard from "./leagueDashboard.ts";
import relatives from "./relatives.ts";

// College stage 28: the college Dashboard (/dashboard/college), BBGM's
// league dashboard for the user's school.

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

test("the college dashboard is the user's school", async () => {
	g.setWithoutSavingToDB("userSid", 2);
	await addPlayer(1, 2);
	await addLine(1, 2, 30, { pts: 21, orb: 2, drb: 6, ast: 3 });
	await addPlayer(2, 2);
	await addLine(2, 2, 30, { pts: 9, orb: 1, drb: 2, ast: 7 });
	// The top scorer in the country plays elsewhere.
	await addPlayer(3, 3);
	await addLine(3, 3, 30, { pts: 25 });
	// Another conference's school: not in the standings box.
	await addPlayer(4, 0);
	await addLine(4, 0, 30, { pts: 5 });

	const inputs = leagueDashboard.processInputs!({ type: "college" } as any);
	assert.deepStrictEqual(inputs, { collegeSid: 2 });
	const data: any = await load(leagueDashboard, inputs as any);

	assert.strictEqual(data.college, true);
	assert.strictEqual(data.collegeDash.tid, schoolTid(2));
	assert.strictEqual(data.region, "Region2");
	assert.strictEqual(data.conf.name, "West Conference");
	assert.strictEqual(`${data.won}-${data.lost}`, "20-10");
	// First of the two West schools.
	assert.strictEqual(data.rank, 1);
	assert.strictEqual(data.playoffRoundsWon, -1);
	assert.deepStrictEqual(
		data.confOrAllTeams.map((t: any) => [t.tid, t.rank, t.gb]),
		[
			[schoolTid(2), 1, 0],
			[schoolTid(3), 2, 15],
		],
	);

	const leader = (list: any[], stat: string) =>
		list.find((row) => row.stat === stat);
	assert.strictEqual(leader(data.teamLeaders, "pts").pid, 1);
	assert.strictEqual(leader(data.teamLeaders, "ast").pid, 2);
	assert.strictEqual(leader(data.teamLeaders, "trb").value, 8);
	assert.strictEqual(leader(data.leagueLeaders, "pts").pid, 3);
	assert.strictEqual(leader(data.leagueLeaders, "pts").tid, schoolTid(3));
	assert.strictEqual(leader(data.leagueLeaders, "pts").abbrev, "S3");
	assert.closeTo(leader(data.leagueLeaders, "pts").value, 25, 1e-9);

	assert.deepStrictEqual(data.starters.map((p: any) => p.pid).sort(), [1, 2]);
	assert.strictEqual(data.startersStats.length, 6);
	// Points 70 a game: tied with every school; allowed 65. (Ties: the pro
	// dashboard's rule, the place in the sorted list.)
	assert.deepStrictEqual(
		data.teamStats.map((row: any) => row.stat),
		["pts", "oppPts", "trb", "ast"],
	);
	for (const row of data.teamStats) {
		assert.isAtLeast(row.rank, 1);
		assert.isAtMost(row.rank, 4);
	}
	assert.closeTo(data.teamStats[0].value, 70, 1e-9);
	assert.strictEqual(data.showPlayoffSeries, false);
	// The pro dashboard's rank line: no conference record beside it.
	assert.notProperty(data, "wonConf");
	// No college games left to play: no calendar, as a pro team's.
	assert.isUndefined(data.calendar);
});

test("a school's own news counts for more in its headlines, as the user's team's", async () => {
	g.setWithoutSavingToDB("userSid", 2);
	await addPlayer(1, 2);
	await addPlayer(3, 3);
	for (const [pid, sid] of [
		[1, 2],
		[3, 3],
	] as const) {
		await idb.cache.events.add({
			type: "collegeAward",
			text: "",
			college: { pos: "G", award: "Player of the Week" },
			pids: [pid],
			tids: [schoolTid(sid)],
			season: SEASON,
			score: 5,
		} as any);
	}
	const inputs = leagueDashboard.processInputs!({ type: "college" } as any);
	const data: any = await load(leagueDashboard, inputs as any);
	assert.deepStrictEqual(
		data.events.map((event: any) => event.tids),
		[[schoolTid(2)]],
	);
});

test("a tournament run shows in place of the conference place", async () => {
	g.setWithoutSavingToDB("userSid", 0);
	const data: any = await load(leagueDashboard, { collegeSid: 0 });
	assert.strictEqual(data.playoffRoundsWon, 6);
	assert.strictEqual(data.roundsWonText, "National champions");
});

test("no school of his own: pick one to follow; pro dashboard as before", async () => {
	const out: any = leagueDashboard.processInputs!({ type: "college" } as any);
	assert.strictEqual(
		out.redirectUrl,
		helpers.leagueUrl(["new_team", "college"]),
	);
	assert.deepStrictEqual(leagueDashboard.processInputs!({} as any), {
		collegeSid: undefined,
	});
});

test("following a school: its dashboard", async () => {
	g.setWithoutSavingToDB("followSid", 1);
	assert.deepStrictEqual(
		leagueDashboard.processInputs!({ type: "college" } as any),
		{ collegeSid: 1 },
	);
	g.setWithoutSavingToDB("followSid", undefined);
});

test("Relatives: a college player's row shows his school", async () => {
	const kid = await addPlayer(1, 2);
	await addLine(1, 2, 30, { pts: 12 });
	const pro = await addPlayer(5, 0);
	pro.tid = 0;
	pro.school = undefined;
	kid.relatives = [{ type: "brother", pid: 5, name: "A B5" }];
	pro.relatives = [{ type: "brother", pid: 1, name: "A B1" }];
	await idb.cache.players.put(kid);
	await idb.cache.players.put(pro);

	const data: any = await load(relatives, { pid: 1 });
	const row = data.players.find((p: any) => p.pid === 1);
	assert.strictEqual(row.bestStats.abbrev, "S2");
	assert.strictEqual(row.bestStats.tid, schoolTid(2));
	assert.strictEqual(row.bestStats.season, SEASON);
	assert.strictEqual(row.college, "Region2 Name2");
	assert.isUndefined(row.bestStats.pts);
});

// The tournaments as rows of the playoffSeries store: in the national
// semifinals school 2 beat school 0, the final against school 1 is next; it
// won its conference's over school 3.
const putTourneys = async () => {
	const team = (sid: number, seed: number, won = 0) => ({
		tid: schoolTid(sid),
		cid: 0,
		seed,
		won,
	});
	await idb.cache.playoffSeries.put({
		season: collegePlayoffKey(SEASON, 0),
		currentRound: 6,
		series: [
			[],
			[],
			[],
			[],
			[],
			[{ home: team(2, 1, 1), away: team(0, 2) }],
			[{ home: team(2, 1), away: team(1, 2) }],
		],
		college: { season: SEASON, kind: "ncaa", name: "National Tournament" },
	});
	await idb.cache.playoffSeries.put({
		season: collegePlayoffKey(SEASON, 101),
		currentRound: 0,
		series: [[{ home: team(2, 1, 1), away: team(3, 2) }]],
		college: {
			season: SEASON,
			kind: "confTourney",
			name: "West Conference Tournament",
			cid: 1,
			champion: schoolTid(2),
		},
	});
};

test("the school's latest tournament game, as a playoff series", async () => {
	g.setWithoutSavingToDB("userSid", 2);
	await putTourneys();
	const data: any = await load(leagueDashboard, { collegeSid: 2 });
	assert.strictEqual(data.showPlayoffSeries, true);
	assert.strictEqual(data.seriesTitle, "National championship");
	assert.strictEqual(data.series.home.tid, schoolTid(2));
	assert.strictEqual(data.series.away.tid, schoolTid(1));
	assert.strictEqual(data.numGamesToWinSeries, 1);
	// (The national tournament's page is the bare one.)
	assert.isUndefined(data.seriesPage);
	// The schools as BBGM's augmentSeries reads them: the regular season
	// is the season less its tournament games.
	assert.strictEqual(data.series.home.abbrev, "S2");
	assert.strictEqual(data.series.away.region, "Region1");
	assert.isUndefined(data.series.home.confRecord);
});

test("a school out of the national tournament: its conference's latest game", async () => {
	g.setWithoutSavingToDB("userSid", 3);
	await putTourneys();
	const data: any = await load(leagueDashboard, { collegeSid: 3 });
	assert.strictEqual(data.showPlayoffSeries, true);
	assert.strictEqual(data.seriesTitle, "West Conference Tournament");
	assert.strictEqual(data.seriesPage, "conf_1");
	assert.strictEqual(data.series.away.tid, schoolTid(3));
	assert.strictEqual(data.series.away.abbrev, "S3");
	assert.strictEqual(data.series.home.won, 1);
	// Its conference record beside the record, as its page shows it.
	assert.deepStrictEqual(data.series.away.confRecord, { won: 5, lost: 25 });
});

// Alex 12-07: a school the college level sent to the draft links to its
// college roster (his last season there), not Best Players From.
test("Relatives: a declared prospect's school links its roster", async () => {
	const kid = await addPlayer(1, 2);
	await addLine(1, 2, 30, { pts: 12 });
	kid.tid = PLAYER.UNDRAFTED;
	kid.school.exit = "draft";
	kid.draft.year = SEASON;
	const pro = await addPlayer(5, 0);
	pro.tid = 0;
	pro.school.exit = "draft";
	pro.draft.year = SEASON - 1;
	kid.relatives = [{ type: "brother", pid: 5, name: "A B5" }];
	pro.relatives = [{ type: "brother", pid: 1, name: "A B1" }];
	await idb.cache.players.put(kid);
	await idb.cache.players.put(pro);

	const data: any = await load(relatives, { pid: 1 });
	const row = (pid: number) => data.players.find((p: any) => p.pid === pid);
	assert.deepEqual(row(1).collegeSchool, {
		tid: schoolTid(2),
		abbrev: "S2",
		season: SEASON,
	});
	assert.deepEqual(row(5).collegeSchool, {
		tid: schoolTid(0),
		abbrev: "S0",
		season: SEASON - 1,
	});
	assert.strictEqual(row(5).college, "Region0 Name0");
});
