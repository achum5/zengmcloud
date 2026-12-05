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
import { proCollege } from "../util/proCollege.ts";
import colleges from "./colleges.ts";
import most from "./most.ts";
import watchList from "./watchList.ts";

// College stage 27: pro pages name a player's school in full (Colleges,
// "Best Players From", the college attr), and the Watch List's College
// season type.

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
	// (Advanced stats as collegeLevel/advStats.ts writes them on the row.)
	values.per = line.pts ?? 0;
	values.ewa = ((line.pts ?? 0) * gp) / 100;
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

// A college player who left S{sid} for the draft and is now a pro.
const addPro = async (pid: number, sid: number, tid = 0) => {
	const p = await addPlayer(pid, sid, SEASON - 2, { exit: "draft" });
	p.tid = tid;
	p.college = `Name${sid}`;
	p.draft = { ...p.draft, year: SEASON - 1, round: 1, pick: pid, tid: 0 };
	await idb.cache.players.put(p);
	return p;
};

test("proCollege: the school he left for the draft, in full", async () => {
	const pro = await addPro(1, 2);
	assert.deepEqual(proCollege(pro), { name: "Region2 Name2", sid: 2 });

	// Still in school, or done without reaching the pros: not on the pro side.
	const inSchool = await addPlayer(2, 1);
	assert.isUndefined(proCollege(inSchool));
	const graduated = await addPlayer(3, 1, SEASON - 4, { exit: "graduated" });
	graduated.tid = PLAYER.RETIRED;
	assert.isUndefined(proCollege(graduated));

	// No college level: p.college as BBGM has it.
	const plain: any = { college: "Duke" };
	assert.deepEqual(proCollege(plain), { name: "Duke" });
	assert.deepEqual(proCollege({ college: "" }), { name: "None" });
	g.setWithoutSavingToDB("collegeLevel", false);
	assert.deepEqual(proCollege(pro), { name: "Name2" });
	g.setWithoutSavingToDB("collegeLevel", true);

	// The college attr everywhere pro pages show it.
	const formatted = await player.format(pro, { attrs: ["college"] });
	assert.strictEqual(formatted!.college, "Region2 Name2");
	const committed = await addPlayer(4, 3, SEASON + 1);
	committed.tid = PLAYER.UNDRAFTED;
	committed.college = "Name3";
	assert.strictEqual(
		(await player.format(committed, { attrs: ["college"] }))!.college,
		"Name3",
	);
});

test("Colleges and Best Players From: schools in full, college players left out", async () => {
	// Two pros from S2 and one from S3, both schools named "Tigers" as
	// p.college has it: two rows, not one.
	for (const [pid, sid] of [
		[1, 2],
		[2, 2],
		[3, 3],
	] as const) {
		const p = await addPro(pid, sid);
		p.college = "Tigers";
		await idb.cache.players.put(p);
		// (The lists read the database.)
		await idb.league.put("players", p);
	}
	// In school: not counted.
	await addPlayer(4, 2);

	const out = await load(colleges, {});
	const byName = new Map<string, any>(
		out.infos.map((info: any) => [info.name, info]),
	);
	assert.deepEqual([...byName.keys()].sort(), [
		"Region2 Name2",
		"Region3 Name3",
	]);
	assert.strictEqual(byName.get("Region2 Name2").numPlayers, 2);

	const list = await load(most, {
		type: "college",
		arg: "Region2 Name2",
		college: false,
	});
	assert.deepEqual(list.players.map((p: any) => p.pid).sort(), [1, 2]);
	// The school links to its History.
	assert.include(list.description, `S2_${schoolTid(2)}`);
});

test("Watch List, College: college lines, school, NIL and class", async () => {
	// In school at S1, watched, with this season's line.
	const sophomore = await addPlayer(1, 1, SEASON - 1, { nil: 250 });
	sophomore.watch = 1;
	await idb.cache.players.put(sophomore);
	await addLine(1, 1, 20, { pts: 20, fg: 8, fga: 15, min: 32 });
	// A pro who played at S2: his last college line.
	const pro = await addPro(2, 2);
	pro.watch = 1;
	await idb.cache.players.put(pro);
	await addLine(2, 2, 30, { pts: 15, fg: 6, fga: 13 }, SEASON - 1);
	// A high school senior: no line.
	const recruit: any = await addPlayer(3, 0, SEASON + 1);
	delete recruit.school;
	recruit.watch = 1;
	await idb.cache.players.put(recruit);

	const out = await load(watchList, {
		playoffs: "college",
		statType: "perGame",
	});
	assert.isTrue(out.college);
	const byPid = new Map<number, any>(out.players.map((p: any) => [p.pid, p]));

	const p1 = byPid.get(1);
	assert.strictEqual(p1.stats.pts, 20);
	assert.strictEqual(p1.stats.gp, 20);
	assert.isAbove(p1.stats.per, 0);
	assert.isNumber(p1.stats.ewa);
	assert.deepEqual(p1.college, {
		tid: schoolTid(1),
		abbrev: "S1",
		nil: 250,
		classLabel: "SO",
	});

	const p2 = byPid.get(2);
	assert.strictEqual(p2.stats.pts, 15);
	// (Last season's line, as the pro page falls back on.)
	assert.strictEqual(p2.stats.gp, 30);
	assert.strictEqual(p2.college.abbrev, "S2");
	assert.strictEqual(p2.college.classLabel, "Pro");
	assert.isUndefined(p2.college.nil);

	const p3 = byPid.get(3);
	assert.strictEqual(p3.stats.gp, 0);
	assert.strictEqual(p3.college.classLabel, "HS");

	// The pro season types are untouched.
	const pro2 = await load(watchList, {
		playoffs: "regularSeason",
		statType: "perGame",
	});
	assert.isFalse(pro2.college);
	assert.isUndefined(pro2.players[0].college);
});
