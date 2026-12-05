import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import { proGameOfLegacy } from "../../common/collegeBox.ts";
import { putCollegeLine } from "../../test/college/collegeLines.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { csvParseRows } from "d3-dsv";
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
import api from "../api/index.ts";
import exportStats from "./exportStats.ts";

// College stage 30: Export Stats on the college side (export_stats/college):
// the pro CSVs at the college level, season averages from the college rows
// with that season's ratings row, and individual games from the box scores
// kept.

const exportCollegeAveragesCsv = (season: number | "all") =>
	api.main.exportPlayerAveragesCsv({ season, level: "college" });
const exportCollegeGamesCsv = (season: number | "all") =>
	api.main.exportPlayerGamesCsv({ season, level: "college" });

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

test("college export page lists the college seasons", async () => {
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON - 2);
	const out = await load(exportStats, { college: true });
	assert.isTrue(out.college);
	assert.deepEqual(
		out.seasons.map((s: { key: string }) => s.key),
		["all", String(SEASON - 2), String(SEASON - 1), String(SEASON)],
	);
	const pro = await load(exportStats, { college: false });
	assert.strictEqual(pro.seasons.length, 9);
});

test("season averages: a row per college line, that season's ratings", async () => {
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON - 1);
	const p = await addPlayer(1, 1);
	// Last season's ratings row, then this season's.
	p.ratings.unshift({ ...p.ratings[0], season: SEASON - 1, ovr: 33 });
	p.ratings.at(-1).ovr = 44;
	await idb.cache.players.put(p);
	await addLine(1, 1, 20, { pts: 20 });
	await addLine(1, 1, 10, { pts: 8 }, SEASON - 1);
	await addPlayer(2, 2);
	await addLine(2, 2, 0, {});

	const rows = csvParseRows(await exportCollegeAveragesCsv("all"));
	const header = rows[0]!;
	assert.deepEqual(header.slice(0, 8), [
		"pid",
		"Name",
		"Pos",
		"Class",
		"Age",
		"NIL",
		"School",
		"Season",
	]);
	const col = (name: string) => header.indexOf(name);
	// (As the pros': a row for every season with a stats row, games or not.)
	assert.strictEqual(rows.length, 4);
	const old = rows[1];
	const now = rows.find(
		(row) => row[0] === "1" && row[col("Season")] === String(SEASON),
	);
	assert.strictEqual(old![col("Season")], String(SEASON - 1));
	assert.strictEqual(old![col("PTS")], "8");
	assert.strictEqual(old![col("Ovr")], "33");
	assert.strictEqual(old![col("Class")], "FR");
	assert.strictEqual(now![col("PTS")], "20");
	assert.strictEqual(now![col("Ovr")], "44");
	assert.strictEqual(now![col("Class")], "SO");
	assert.strictEqual(now![col("School")], "S1");

	const one = csvParseRows(await exportCollegeAveragesCsv(SEASON));
	assert.strictEqual(one.length, 3);
});

test("individual games from the box scores", async () => {
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON);
	const line = (pid: number, pts: number, min: number) => [
		pid,
		`A B${pid}`,
		"G",
		...COLLEGE_BOX_STATS.map((key) =>
			key === "pts" ? pts : key === "min" ? min : key === "fga" ? 10 : 0,
		),
	];
	await idb.league.put(
		"games",
		proGameOfLegacy({
			gid: SEASON * 100000 + 1,
			season: SEASON,
			day: 3,
			kind: "ncaa",
			overtimes: 0,
			teams: [
				{
					sid: 1,
					pts: 70,
					ptsQtrs: [35, 35],
					stats: COLLEGE_TEAM_STATS.map(() => 0),
					players: [line(1, 30, 35), line(3, 0, 0)],
				},
				{
					sid: 2,
					pts: 60,
					ptsQtrs: [30, 30],
					stats: COLLEGE_TEAM_STATS.map(() => 0),
					players: [line(2, 22, 30)],
				},
			],
			won: { sid: 1, pts: 70 },
			lost: { sid: 2, pts: 60 },
		} as any),
	);
	const rows = csvParseRows(await exportCollegeGamesCsv(SEASON));
	const header = rows[0]!;
	const col = (name: string) => header.indexOf(name);
	// (As the pros': a row for everyone in the box score.)
	assert.strictEqual(rows.length, 4);
	const [a, , b] = rows.slice(1);
	assert.strictEqual(a![col("School")], "S1");
	assert.strictEqual(a![col("Opp")], "S2");
	assert.strictEqual(a![col("Score")], "70-60");
	assert.strictEqual(a![col("WL")], "W");
	assert.strictEqual(a![col("Postseason")], "true");
	assert.strictEqual(a![col("PTS")], "30");
	assert.strictEqual(b![col("Score")], "60-70");
	assert.strictEqual(b![col("WL")], "L");
	assert.strictEqual(
		csvParseRows(await exportCollegeGamesCsv(SEASON - 1)).length,
		1,
	);
});
