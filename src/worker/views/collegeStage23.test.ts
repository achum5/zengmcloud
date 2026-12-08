import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
	putLegacySchoolSeasonInDb,
} from "../../test/college/schoolSeasons.ts";
import {
	type LegacyCollegeGame,
	proGameOfLegacy,
} from "../../common/collegeBox.ts";
import { putCollegeLine } from "../../test/college/collegeLines.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { schoolTid } from "../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	COLLEGE_TEAM_STATS,
	type CollegeGame,
	type LegacySchoolSeason,
} from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import { featsOfCollegeBoxScore as collegeFeatsOf } from "../core/collegeLevel/feats.ts";
import { withCollegeRules } from "../core/collegeLevel/sim.ts";
import checkStatisticalFeatBasketball from "../core/player/checkStatisticalFeat.basketball.ts";
import leagueStats from "./leagueStats.ts";
import teamStatDists from "./teamStatDists.ts";
import playerRatingDists from "./playerRatingDists.ts";
import playerStatDists from "./playerStatDists.ts";
import playerGraphs from "./playerGraphs.ts";
import playerFeats from "./playerFeats.ts";
import playerBios from "./playerBios.ts";
import draftHistory from "./draftHistory.ts";

// College stage 23: Statistical Feats, League Stats, Player Bios, Player
// Graphs, the distributions pages and Draft History's College column.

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

const addPlayer = async (pid: number, sid: number, year0 = SEASON - 1) => {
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

const addSeason = async () => {
	for (let pid = 1; pid <= 14; pid++) {
		await addPlayer(pid, pid % 4);
		await addLine(pid, pid % 4, 30, {
			pts: 30 - pid,
			drb: 5,
			ast: 3,
			fg: 9,
			fga: 16,
		});
	}
};

const load = (view: any, inputs: Record<string, unknown>) =>
	view.load({
		inputs,
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});

const boxRow = (
	pid: number,
	line: Partial<Record<(typeof COLLEGE_BOX_STATS)[number], number>>,
): (number | string)[] => [
	pid,
	`P${pid}`,
	"G",
	...COLLEGE_BOX_STATS.map((key) => line[key] ?? (key === "min" ? 30 : 0)),
];

const gameLegacy = (kind: CollegeGame["kind"]): LegacyCollegeGame => ({
	gid: 10_000_001,
	season: SEASON,
	day: 5,
	kind,
	overtimes: 1,
	teams: [
		{
			sid: 0,
			pts: 80,
			ptsQtrs: [40, 30, 10],
			stats: [],
			players: [
				// A triple double.
				boxRow(1, { pts: 12, drb: 10, ast: 10 }),
				// 46 points: 50 scaled to a 40 minute game.
				boxRow(2, { pts: 46 }),
				// 45: not quite.
				boxRow(3, { pts: 45 }),
			],
		},
		{
			sid: 1,
			pts: 75,
			ptsQtrs: [35, 30, 10],
			stats: [],
			players: [boxRow(4, { pts: 9, drb: 10, ast: 10, stl: 10 })],
		},
	],
	won: { sid: 0, pts: 80 },
	lost: { sid: 1, pts: 75 },
});
const game = (...args: Parameters<typeof gameLegacy>) =>
	proGameOfLegacy(gameLegacy(...args));

// A line BBGM's feat checker passes, under the college game's rules.
const isCollegeFeat = (stat: Record<string, number>) =>
	withCollegeRules(
		() =>
			checkStatisticalFeatBasketball({ stat } as never, undefined, false).feats,
	) !== undefined;

test("feats: BBGM's marks scaled to a 40 minute game", () => {
	assert.isTrue(
		isCollegeFeat({ pts: 46, orb: 0, drb: 0, ast: 0, stl: 0, blk: 0, tp: 0 }),
	);
	assert.isFalse(
		isCollegeFeat({ pts: 45, orb: 0, drb: 0, ast: 0, stl: 0, blk: 0, tp: 0 }),
	);
	assert.isTrue(
		isCollegeFeat({ pts: 10, orb: 4, drb: 6, ast: 10, stl: 0, blk: 0, tp: 0 }),
	);
	assert.isFalse(
		isCollegeFeat({ pts: 10, orb: 4, drb: 5, ast: 10, stl: 0, blk: 0, tp: 0 }),
	);
	assert.isTrue(
		isCollegeFeat({ pts: 30, orb: 0, drb: 0, ast: 0, stl: 0, blk: 0, tp: 10 }),
	);

	const feats = collegeFeatsOf(game("ncaa"));
	assert.deepStrictEqual(
		feats.map((feat) => feat.pid),
		[1, 2, 4],
	);
	const [triple, , loser] = feats;
	assert.strictEqual(triple!.tid, schoolTid(0));
	assert.strictEqual(triple!.oppTid, schoolTid(1));
	assert.strictEqual(triple!.result, "W");
	assert.strictEqual(triple!.score, "80-75");
	assert.strictEqual(triple!.numPeriods, 2);
	assert.strictEqual(triple!.overtimes, 1);
	assert.isTrue(triple!.playoffs);
	assert.strictEqual(triple!.stats.ast, 10);
	assert.strictEqual(loser!.result, "L");
	assert.isFalse(collegeFeatsOf(game("conf"))[0]!.playoffs);
});

test("Statistical Feats page: the schools' feats, not the pros'", async () => {
	for (const feat of collegeFeatsOf(game("reg"))) {
		await idb.cache.playerFeats.add(feat as never);
	}
	await idb.cache.playerFeats.add({
		...collegeFeatsOf(game("reg"))[0]!,
		tid: 0,
		oppTid: 1,
		gid: 5,
	});

	const all: any = await load(playerFeats, { team: "college", season: "all" });
	assert.isTrue(all.college);
	assert.strictEqual(all.feats.length, 3);
	assert.strictEqual(all.feats[0].abbrev, "S0");
	assert.strictEqual(all.feats[0].oppAbbrev, "S1");
	assert.strictEqual(all.feats[0].stats.trb, 10);
	assert.include(all.feats[0].score, "OT");

	const one: any = await load(playerFeats, {
		team: schoolTid(1),
		season: SEASON,
	});
	assert.deepStrictEqual(
		one.feats.map((feat: any) => feat.pid),
		[4],
	);

	const pro: any = await load(playerFeats, { team: "all", season: "all" });
	assert.isFalse(pro.college);
	assert.strictEqual(pro.feats.length, 1);
});

test("League Stats: each season's average school, or one school's seasons", async () => {
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON - 1);
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	await putLegacySchoolSeasonInDb(schoolSeason(0, 20, 10, SEASON - 1));
	await putLegacySchoolSeasonInDb(schoolSeason(1, 10, 20, SEASON - 1));
	await addSeason();

	const all: any = await load(leagueStats, {
		team: "college",
		teamOpponent: "team",
		playoffs: "regularSeason",
	});
	assert.deepStrictEqual(
		all.seasons.map((s: any) => [s.season, s.numTeams]),
		[
			[SEASON - 1, 2],
			[SEASON, 4],
		],
	);
	const now = all.seasons[1]!.stats as any;
	assert.strictEqual(now.gp, 30);
	assert.closeTo(now.pts, 70, 1e-9);
	assert.closeTo(now.won, 17, 1e-9);
	assert.isTrue(now.avgAge > 0);
	assert.notInclude(all.stats, "mov");

	const one: any = await load(leagueStats, {
		team: schoolTid(1),
		teamOpponent: "team",
		playoffs: "regularSeason",
	});
	assert.deepStrictEqual(
		one.seasons.map((s: any) => [s.season, s.stats.won]),
		[
			[SEASON - 1, 10],
			[SEASON, 15],
		],
	);
});

test("distributions: college players' ratings and stats, the schools' stats", async () => {
	await addSeason();
	// (The pro views, their college players.)
	const ratings: any = await load(playerRatingDists, {
		season: SEASON,
		college: true,
	});
	assert.isTrue(ratings.college);
	assert.strictEqual(ratings.ratingsAll.ovr!.length, 14);
	assert.strictEqual(ratings.ratingsAll.hgt!.length, 14);

	const stats: any = await load(playerStatDists, {
		season: SEASON,
		statType: "perGame",
		college: true,
	});
	assert.strictEqual(stats.statsAll.pts!.length, 14);
	assert.include(stats.statsAll.pts!, 29);

	const advanced: any = await load(playerStatDists, {
		season: SEASON,
		statType: "advanced",
		college: true,
	});
	assert.strictEqual(advanced.statsAll.per!.length, 14);

	const teams: any = await load(teamStatDists, {
		season: SEASON,
		college: true,
	});
	assert.deepStrictEqual(teams.statsAll.won, [28, 15, 20, 5]);
	assert.deepStrictEqual(teams.statsAll.pts, [70, 70, 70, 70]);
	assert.deepStrictEqual(teams.statsAll.oppPts, [65, 65, 65, 65]);
});

test("Player Graphs: a college axis, a season or the college career", async () => {
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON - 1);
	await addSeason();
	await addLine(1, 1, 10, { pts: 9 }, SEASON - 1);

	// The pro Player Graphs view, both axes on college players.
	const graphs = async (
		statTypeX: string,
		seasonX: number | "career",
		statTypeY = "perGame",
	): Promise<any> =>
		load(playerGraphs, {
			seasonX,
			seasonY: SEASON,
			playoffsX: "college",
			playoffsY: "college",
			minGames: "0",
			isBareUrl: false,
			statTypeX,
			statTypeY,
			statX: undefined,
			statY: undefined,
		});

	const season = (await graphs("perGame", SEASON)).playersX;
	assert.strictEqual(season.length, 14);
	assert.strictEqual(
		season.find((p: any) => p.pid === 1)!.stats.pts.toFixed(1),
		"29.0",
	);

	const career = (await graphs("totals", "career")).playersX;
	const p1 = career.find((p: any) => p.pid === 1)!;
	assert.strictEqual(p1.stats.gp, 40);
	assert.strictEqual(p1.stats.pts, 29 * 30 + 9 * 10);

	const ratings = await graphs("ratings", SEASON);
	assert.strictEqual(typeof ratings.playersX[0]!.ratings!.ovr, "number");
	// (College lines are BBGM's game sim's, blocks against included.)
	assert.include(ratings.statsY, "ba");
	assert.deepStrictEqual((await graphs("bio", SEASON)).statsX, ["age"]);
	// College lines have their advanced stats, shot locations and game highs.
	assert.include((await graphs("advanced", SEASON)).statsX, "per");
	assert.include((await graphs("shotLocations", SEASON)).statsX, "fgAtRim");
	assert.strictEqual(
		(await graphs("gameHighs", SEASON)).statTypeX,
		"gameHighs",
	);
});

test("Player Bios: a season's college players with class and school", async () => {
	await addSeason();
	const out: any = await load(playerBios, { team: "college", season: SEASON });
	assert.isTrue(out.college);
	assert.strictEqual(out.players.length, 14);
	const p = out.players.find((p: any) => p.pid === 1);
	assert.strictEqual(p.classLabel, "SO");
	assert.strictEqual(p.stats.abbrev, "S1");
	assert.strictEqual(p.mood, undefined);
});

test("Draft History: each pick's school", async () => {
	const drafted = await addPlayer(1, 2);
	drafted.tid = 0;
	drafted.school.exit = "draft";
	drafted.college = "Name2";
	drafted.draft = {
		...drafted.draft,
		year: SEASON - 1,
		round: 1,
		pick: 3,
		tid: 0,
		originalTid: 0,
	};
	await idb.cache.players.put(drafted);
	const out: any = await load(draftHistory, { season: SEASON - 1 });
	const row = out.players.find((p: any) => p.pid === 1);
	assert.strictEqual(row.collegeTid, schoolTid(2));
	// (The college attr names the school in full since stage 27.)
	assert.strictEqual(row.college, "Region2 Name2");
});

// Alex 12-08: a pro from before the college level whose College line is one
// of the league's schools links that school's History; any other college
// stays a name (Best Players From).
test("Draft History: an older pro's college that is a school of the league", async () => {
	const old = await addPlayer(1, 2);
	const other = await addPlayer(2, 2);
	for (const [p, college] of [
		[old, "Duke"],
		[other, "Wharton"],
	] as const) {
		p.tid = 0;
		delete p.school;
		p.college = college;
		p.draft = {
			...p.draft,
			year: SEASON - 1,
			round: 1,
			pick: p.pid,
			tid: 0,
			originalTid: 0,
		};
		await idb.cache.players.put(p);
	}
	const out: any = await load(draftHistory, { season: SEASON - 1 });
	const row = (pid: number) => out.players.find((p: any) => p.pid === pid);
	// (Duke is built-in school 3.)
	assert.strictEqual(row(1).collegeTid, schoolTid(3));
	assert.strictEqual(row(1).college, "Duke");
	assert.isUndefined(row(2).collegeTid);
	assert.strictEqual(row(2).college, "Wharton");
});
