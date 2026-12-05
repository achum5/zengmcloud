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
import headToHeadAll from "./headToHeadAll.ts";
import { moveLegacySchoolHeadToHeads } from "../core/collegeLevel/headToHead.ts";

// The pro Head-to-Head (all teams) view, on the college side.
const collegeHeadToHeadAll = async ({
	cid,
	season,
	type,
}: {
	cid: number;
	season: number | "all";
	type: string;
}): Promise<any> =>
	(headToHeadAll as any).load({
		inputs: { cid, season, type, college: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
import most from "./most.ts";
import { rowOfCollegeAwards } from "../../common/college.ts";

// The pro Player Rankings view, on the college side.
const collegeMost = async (type: string): Promise<any> =>
	(most as any).load({
		inputs: { type, arg: undefined, college: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});

// College stage 26: Head-to-Head by conference, and the Frivolities player
// lists for college careers.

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
	// (Advanced stats as collegeLevel/advStats.ts writes them: a value
	// that grows with scoring.)
	values.ewa = ((line.pts ?? 0) * gp) / 100;
	values.per = line.pts ?? 0;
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

test("Head-to-Head: a conference's schools against each other", async () => {
	const ss0 = schoolSeason(0, 28, 2, SEASON, 6);
	ss0.h2h = { 1: [2, 0, 150, 130], 2: [1, 0, 70, 60] };
	ss0.h2hPost = { 1: [1, 0, 80, 70] };
	const ss1 = schoolSeason(1, 15, 15, SEASON, 5);
	ss1.h2h = { 0: [0, 2, 130, 150] };
	ss1.h2hPost = { 0: [0, 1, 70, 80] };
	await putLegacySchoolSeason(ss0);
	await putLegacySchoolSeason(ss1);
	// (Kept on the season rows by an older build: moved to headToHeads.)
	await moveLegacySchoolHeadToHeads();

	const out = await collegeHeadToHeadAll({
		cid: 0,
		season: SEASON,
		type: "combined",
	});
	assert.strictEqual(out.cid, 0);
	assert.deepEqual(
		out.teams.map((t: any) => t.abbrev),
		["S0", "S1"],
	);
	const s0 = out.infoByTidByTid.get(schoolTid(0))!;
	// (S2 is in the other conference: left out.)
	assert.deepEqual([...s0.keys()], [schoolTid(1)]);
	assert.deepEqual(
		[s0.get(schoolTid(1))!.won, s0.get(schoolTid(1))!.lost],
		[3, 0],
	);
	assert.strictEqual(
		out.infoByTidByTid.get(schoolTid(1))!.get(schoolTid(0))!.lost,
		3,
	);

	const regular = await collegeHeadToHeadAll({
		cid: 0,
		season: "all",
		type: "regularSeason",
	});
	assert.strictEqual(
		regular.infoByTidByTid.get(schoolTid(0))!.get(schoolTid(1))!.won,
		2,
	);

	// An unknown conference: the first one.
	assert.strictEqual(
		(await collegeHeadToHeadAll({ cid: 9, season: SEASON, type: "combined" }))
			.cid,
		0,
	);
});

const twoSeasons = async () => {
	// 1: a star at S0 (the champion) two seasons, five-star recruit.
	await addPlayer(1, 0, SEASON - 1, { stars: 5 });
	await addLine(1, 0, 30, { pts: 25, fg: 10, fga: 15 }, SEASON - 1);
	await addLine(1, 0, 30, { pts: 25, fg: 10, fga: 15 });
	// 2: good, two schools (S2 then S3), two-star, never a champion.
	await addPlayer(2, 3, SEASON - 1, { stars: 2 });
	await addLine(2, 2, 30, { pts: 18, fg: 7, fga: 12 }, SEASON - 1);
	await addLine(2, 3, 30, { pts: 18, fg: 7, fga: 12 });
	// 3: a five-star bust who left: one poor season at S3.
	const bust = await addPlayer(3, 3, SEASON, { stars: 5 });
	bust.tid = PLAYER.RETIRED;
	await idb.cache.players.put(bust);
	await addLine(3, 3, 10, { pts: 2, fg: 1, fga: 8, min: 10 });
};

test("Player Rankings: college careers by BBGM's lists", async () => {
	await twoSeasons();

	const noTitle = await collegeMost("no_ring");
	assert.deepEqual(
		noTitle.players.map((p: any) => p.pid),
		[2, 3],
	);
	assert.isTrue(noTitle.college);
	assert.strictEqual(noTitle.title, "Best Players Without a Title");
	// His best season and his career, in college lines.
	const p2 = noTitle.players[0]!;
	assert.strictEqual(p2.careerStats.gp, 60);
	assert.strictEqual(p2.careerStats.pts, 18);
	assert.deepEqual(p2.statsTids, [schoolTid(2), schoolTid(3)]);
	// Still in school: no last season.
	assert.strictEqual(p2.retiredYear, Infinity);

	const schools = await collegeMost("teams");
	assert.deepEqual(
		[schools.players[0].pid, schools.players[0].most.value],
		[2, 2],
	);

	const freshmen = await collegeMost("rookies");
	// (As BBGM's rookies: a freshman season and another after it.)
	assert.deepEqual(
		freshmen.players.map((p: any) => p.pid),
		[1, 2],
	);
	assert.strictEqual(
		freshmen.players[0]!.most.extra?.bestSeasonOverride,
		SEASON - 1,
	);

	const oneSchool = await collegeMost("one_team");
	assert.strictEqual(oneSchool.players[0]!.pid, 1);
	assert.strictEqual(oneSchool.players[0]!.most.value, 2);
	assert.strictEqual(oneSchool.players[0]!.most.extra?.abbrev, "S0");

	const noTourney = await collegeMost("games_no_playoffs");
	// (S1 was in the tournament, S2 and S3 weren't; S0 won it.)
	assert.deepEqual(
		noTourney.players.map((p: any) => p.pid),
		[2, 3],
	);
});

test("Recruiting busts and steals: stars against college careers", async () => {
	await twoSeasons();

	const busts = await collegeMost("recruit_busts");
	// (1 is still in school.)
	assert.deepEqual(
		busts.players.map((p: any) => p.pid),
		[3],
	);
	assert.strictEqual(busts.players[0]!.most.extra?.stars, 5);
	assert.strictEqual(busts.players[0]!.retiredYear, SEASON);

	const steals = await collegeMost("recruit_steals");
	assert.deepEqual(
		steals.players.map((p: any) => p.pid),
		[2],
	);
	assert.strictEqual(steals.players[0]!.most.extra?.abbrev, "S2");
});

test("Players of the Year by age; progs in college", async () => {
	await twoSeasons();
	const p1 = (await idb.cache.players.get(1))!;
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
	p1.ratings = [
		{ ...p1.ratings.at(-1)!, season: SEASON - 1, ovr: 40, fuzz: 0 },
		{ ...p1.ratings.at(-1)!, season: SEASON, ovr: 47, fuzz: 0 },
	];
	await idb.cache.players.put(p1);

	const oldest = await collegeMost("oldest_mvp");
	assert.deepEqual(
		oldest.players.map((p: any) => p.pid),
		[1],
	);
	assert.strictEqual(oldest.players[0]!.most.extra?.age, SEASON - p1.born.year);

	const noPoy = await collegeMost("no_mvp");
	assert.notInclude(
		noPoy.players.map((p: any) => p.pid),
		1,
	);

	const progs = await collegeMost("progs");
	const prog1 = progs.players.find((p: any) => p.pid === 1)!;
	assert.strictEqual(prog1.most.value, 7);
	assert.strictEqual(prog1.most.extra?.bestSeasonOverride, SEASON);
});
