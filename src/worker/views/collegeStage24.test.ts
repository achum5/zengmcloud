import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import {
	type LegacyCollegeGame,
	proGameOfLegacy,
} from "../../common/collegeBox.ts";
import { putCollegeLine } from "../../test/college/collegeLines.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../common/constants.ts";
import { rowOfCollegeAwards, schoolTid } from "../../common/college.ts";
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
import { formatEventText } from "../util/formatEventText.ts";
import { player } from "../core/index.ts";
import { collegeFeatLevel } from "../core/collegeLevel/feats.ts";
import {
	COLLEGE_HOF_AWARD,
	inductCollegeHof,
	moveLegacyCollegeHof,
} from "../core/collegeLevel/hallOfFame.ts";
import { advancedPlayerSearch } from "../api/advancedPlayerSearch.ts";
import { processEvents } from "./news.ts";
import teamGraphs from "./teamGraphs.ts";
import hallOfFame from "./hallOfFame.ts";

// College stage 24: feats in the News Feed, Team Graphs, Advanced Player
// Search and the College Hall of Fame.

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

test("feat news: the pros' feat story for a college feat", async () => {
	for (const pid of [1, 2, 4]) {
		await addPlayer(pid, pid === 4 ? 1 : 0);
	}
	// A college game's lines checked by the pros' checker
	// (player/checkStatisticalFeat.ts), as collegeLevel/sim.ts checks them.
	const box = game("reg");
	const results = {
		gid: box.gid,
		overtimes: box.overtimes,
		team: box.teams.map((t) => ({
			id: t.tid,
			stat: { pts: t.pts },
			player: t.players.map((line: any) => ({
				id: line.pid,
				name: line.name,
				pos: line.pos,
				stat: line,
			})),
		})),
	};
	const level = collegeFeatLevel(SEASON, "reg");
	const found: number[] = [];
	for (const t of results.team) {
		for (const p of t.player) {
			if (
				await player.checkStatisticalFeat(
					p.id,
					t.id,
					p as never,
					results as never,
					{},
					level,
				)
			) {
				found.push(p.id);
			}
		}
	}
	assert.deepEqual(found, [1, 2, 4]);

	const feats = await idb.cache.playerFeats.getAll();
	assert.deepEqual(
		feats.map((feat) => [feat.pid, feat.tid, feat.season, feat.numPeriods]),
		[
			[1, schoolTid(0), SEASON, 2],
			[2, schoolTid(0), SEASON, 2],
			[4, schoolTid(1), SEASON, 2],
		],
	);

	const events = await idb.cache.events.getAll();
	assert.deepEqual(
		events.map((event) => event.type),
		["playerFeat", "playerFeat", "playerFeat"],
	);
	const texts = await Promise.all(
		events.map((event) => formatEventText(event)),
	);
	assert.include(
		texts[0]!,
		'>P1</a> had <a href="/l/0/game_log/S0_100000/2030/10000001">12 points, 10 rebounds and 10 assists</a> in an 80-75 win over the Region1 Name1.',
	);
	assert.match(texts[1]!, /had <a [^>]*>46 points<\/a> in an 80-75 win/);
	assert.match(texts[2]!, /in a 75-80 loss to the Region0 Name0\.$/);

	// The college News Feed, not the pro one.
	const college = await processEvents(events, { college: true, level: "all" });
	assert.strictEqual(college.length, 3);
	assert.strictEqual(college[0]!.tid, schoolTid(0));
	const pro = await processEvents(events, { level: "all" });
	assert.strictEqual(pro.length, 0);
});

test("Team Graphs: college axes plot the schools", async () => {
	await addSeason();
	const out: any = await load(teamGraphs, {
		seasonX: SEASON,
		seasonY: SEASON,
		playoffsX: "college",
		playoffsY: "college",
		isBareUrl: false,
		statTypeX: "standings",
		statTypeY: "team",
		statX: "winp",
		statY: "pts",
	});
	assert.isTrue(out.college);
	assert.strictEqual(out.statTypeX, "standings");
	assert.include(out.statsX, "wonConf");
	assert.notInclude(out.statsX, "wonDiv");
	assert.strictEqual(out.teamsX.length, 4);
	const s0 = out.teamsX.find((t: any) => t.tid === schoolTid(0));
	assert.strictEqual(s0.seasonAttrs.won, 28);
	assert.closeTo(s0.seasonAttrs.winp, 28 / 30, 1e-9);
	assert.strictEqual(s0.abbrev, "S0");
	assert.strictEqual(s0.seasonAttrs.season, SEASON);
	assert.strictEqual(out.teamsY.length, 4);
	assert.closeTo(
		out.teamsY.find((t: any) => t.tid === schoolTid(0)).stats.pts,
		70,
		1e-9,
	);

	// A pro axis stays a pro axis.
	const pro: any = await load(teamGraphs, {
		seasonX: SEASON,
		seasonY: SEASON,
		playoffsX: "regularSeason",
		playoffsY: "college",
		isBareUrl: false,
		statTypeX: "standings",
		statTypeY: "standings",
		statX: "won",
		statY: "won",
	});
	assert.isFalse(pro.college);
	assert.isTrue(pro.teamsX.every((t: any) => t.tid < schoolTid(0)));
});

const search = (overrides: Record<string, unknown>) =>
	advancedPlayerSearch({
		seasonStart: SEASON,
		seasonEnd: SEASON,
		singleSeason: "singleSeason",
		playoffs: "college",
		statType: "perGame",
		filters: [],
		showStatTypes: [],
		...overrides,
	} as any);

test("Advanced Player Search: college players, a school's, a range summed", async () => {
	await addSeason();
	const pts25 = {
		category: "regular",
		key: "pts",
		operator: ">",
		value: 25,
	};
	const found = await search({ filters: [pts25] });
	assert.sameMembers(
		found.map((p) => p.pid),
		[1, 2, 3, 4],
	);
	const p1 = found.find((p) => p.pid === 1)!;
	assert.strictEqual(p1.stats.abbrev, "S1");
	assert.strictEqual(p1.stats.season, SEASON);
	assert.closeTo(p1.stats.pts as number, 29, 1e-9);

	// One school.
	const atS1 = await search({
		filters: [
			pts25,
			{
				category: "bio",
				key: "abbrev",
				operator: "is exactly",
				value: "S1_100001",
			},
		],
	});
	assert.deepEqual(
		atS1.map((p) => p.pid),
		[1],
	);

	// Totals over two seasons, his best college ratings.
	await addLine(1, 1, 30, { pts: 10 }, SEASON - 1);
	const totals = await search({
		seasonStart: SEASON - 1,
		singleSeason: "totals",
		statType: "totals",
		filters: [{ category: "regular", key: "pts", operator: ">", value: 1000 }],
	});
	assert.deepEqual(
		totals.map((p) => p.pid),
		[1],
	);
	assert.strictEqual(totals[0]!.stats.pts, 29 * 30 + 10 * 30);
	assert.strictEqual(totals[0]!.stats.seasonStart, SEASON - 1);
	assert.strictEqual(totals[0]!.stats.seasonEnd, SEASON);
});

test("College Hall of Fame: BBGM's bar over a college career, as it ends", async () => {
	// Four great seasons (win shares and EWA, as BBGM's measure takes them)
	// on the national champion: (7 + 6) / 2 a season, 52 against the bar's
	// 170 x COLLEGE_HOF_SCALE.
	const star = await addPlayer(1, 0, SEASON - 3);
	for (let season = SEASON - 3; season <= SEASON; season++) {
		await putCollegeLine({
			pid: 1,
			sid: 0,
			season,
			values: { gp: 30, gs: 30, min: 900, pts: 600, ows: 5, dws: 2, ewa: 6 },
		});
	}
	// One good season.
	const good = await addPlayer(2, 2, SEASON);
	await putCollegeLine({
		pid: 2,
		sid: 2,
		season: SEASON,
		values: { gp: 30, gs: 30, min: 900, pts: 450, ows: 3, dws: 2, ewa: 5 },
	});
	assert.isTrue(player.madeHof(star, "college"));
	assert.isFalse(player.madeHof(good, "college"));
	// (Not the pros': no pro seasons.)
	assert.isFalse(player.madeHof(star));

	await inductCollegeHof([star, good]);
	// (The news goes out as the pros' does, not waited on.)
	await new Promise((resolve) => setTimeout(resolve, 0));
	assert.strictEqual(star.collegeHof, 1);
	assert.isUndefined(good.collegeHof);
	assert.isUndefined(star.hof);
	assert.isTrue(star.awards.some((a: any) => a.type === COLLEGE_HOF_AWARD));
	assert.isFalse(good.awards.some((a: any) => a.type === COLLEGE_HOF_AWARD));
	const [event] = await idb.cache.events.getAll();
	assert.strictEqual(event!.type, "hallOfFame");
	assert.deepEqual(event!.tids, [schoolTid(0)]);
	assert.match(
		(await formatEventText(event!))!,
		/was inducted into the <a href="[^"]*hall_of_fame\/college">College Hall of Fame<\/a>\.$/,
	);

	// Not twice.
	await inductCollegeHof([star]);
	assert.strictEqual(
		star.awards.filter((a: any) => a.type === COLLEGE_HOF_AWARD).length,
		1,
	);

	// An older save's list of inductees: onto the players.
	g.setWithoutSavingToDB("collegeHof", [2]);
	await idb.cache.players.put(good);
	await moveLegacyCollegeHof();
	assert.strictEqual((await idb.cache.players.get(2))!.collegeHof, 1);
	assert.isUndefined(g.get("collegeHof"));
	const back = (await idb.cache.players.get(2))!;
	delete back.collegeHof;
	await idb.cache.players.put(back);

	await idb.cache.players.put(star);
	// (His Player of the Year in the awards store, as doCollegeAwards saves
	// it beside his own list.)
	await idb.cache.awards.put(
		rowOfCollegeAwards({
			season: SEASON,
			awards: [
				{
					shortName: "POY",
					name: "Player of the Year",
					formula: "",
					showStats: "offense",
					winner: [{ pid: 1, tid: schoolTid(0), name: "A B1" }],
				},
			],
		} as any),
	);
	const page: any = await load(hallOfFame, { college: true });
	assert.isTrue(page.college);
	assert.strictEqual(page.players.length, 1);
	const row = page.players[0];
	assert.strictEqual(row.countMvp, 1);
	assert.strictEqual(row.countTitles, 1);
	assert.strictEqual(row.retiredYear, SEASON);
	assert.strictEqual(row.bestStats.abbrev, "S0");
	assert.closeTo(row.careerStats.pts, 20, 1e-9);
	assert.deepEqual(row.statsTids, [schoolTid(0)]);
	assert.include(page.stats, "per");
});
