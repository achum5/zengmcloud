import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../common/constants.ts";
import {
	COLLEGE_TEAM_STATS,
	type LegacySchoolSeason,
} from "../../common/collegeTypes.ts";
import { schoolTid } from "../../common/college.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import { simCollegeGames } from "../core/collegeLevel/sim.ts";
import { sideBarSid } from "../core/collegeLevel/topBar.ts";
import { boxScore } from "./gameLog.ts";
import lineups from "./lineups.ts";

// College stage 31: college games keep who was on the floor and when (as pro
// games do), so the college box score has the pro one's charts, +/- and
// blocks against, and a school has BBGM's Lineups page; the scores bar's
// school games in a pro league whose user coaches a school.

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

const addRoster = async (sid: number) => {
	for (let i = 0; i < 13; i++) {
		const pid = sid * 100 + i;
		const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
			firstName: "A",
			lastName: `B${pid}`,
		} as any);
		await player.develop(p, 0);
		p.pid = pid;
		p.ratings.at(-1).season = SEASON;
		p.school = { sid, year0: SEASON - 1 };
		placeCollegePlayer(p, SEASON);
		p.injury = { type: "Healthy", gamesRemaining: 0 };
		await idb.cache.players.put(p);
	}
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

const playTwo = async () => {
	for (const sid of [0, 1, 2, 3]) {
		await addRoster(sid);
	}
	await simCollegeGames([
		{
			gid: 10000001,
			day: 1,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "conf",
		},
		{
			gid: 10000002,
			day: 1,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "reg",
		},
	]);
};

test("a college game keeps its flow, and the box score shows it", async () => {
	await playTwo();
	const game = await idb.cache.games.get(10000001);
	assert.isAbove(game!.stints!.length, 0);
	assert.isAbove(game!.shifts!.length, 0);

	// The pro box score, run on it.
	const box: any = await boxScore(10000001);
	assert.isDefined(box.charts);
	assert.strictEqual(box.charts.periodEnds.length, 2 + box.overtimes);
	assert.strictEqual(box.charts.lineups.length, 2);
	assert.isAbove(box.charts.lineups[0].length, 0);
	assert.isAbove(box.charts.rotation[0].length, 4);
	// The final score at the end of the lead chart.
	const last = box.charts.scores.at(-1);
	assert.strictEqual(last[1], box.teams[0].pts);
	assert.strictEqual(last[2], box.teams[1].pts);
	// Each point counts for the five on the floor: +/- adds up to five times
	// the margin.
	for (const [i, t] of box.teams.entries()) {
		const margin = t.pts - box.teams[1 - i].pts;
		const sum = t.players.reduce((total: number, p: any) => total + p.pm, 0);
		assert.strictEqual(sum, 5 * margin);
		assert.strictEqual(
			t.ba,
			t.players.reduce((total: number, p: any) => total + p.ba, 0),
		);
	}
	assert.isTrue(
		box.teams.some((t: any) => t.players.some((p: any) => p.pm !== 0)),
	);
});

test("slim box scores keep no flow", async () => {
	g.setWithoutSavingToDB("collegeGameDetail", "slim");
	await playTwo();
	// (A non-conference game; conference games... all regular season games
	// are slim unless a user's school plays.)
	const game = await idb.cache.games.get(10000002);
	assert.deepEqual(game?.teams[0].players, []);
	assert.isUndefined(game?.stints);
	assert.isUndefined(game?.shifts);
	assert.isUndefined(game?.flow);
});

test("a school's Lineups page", async () => {
	await playTwo();
	const tid = schoolTid(0);
	const out = await load(lineups, {
		abbrev: "S0",
		tid,
		season: SEASON,
		playoffs: "regularSeason",
	});
	assert.strictEqual(out.numGames, 1);
	assert.isAbove(out.lineups.length, 0);
	assert.strictEqual(out.lineups[0].pids.length, 5);
	assert.strictEqual(out.lineups[0].gp, 1);
	for (const pid of out.lineups[0].pids) {
		assert.strictEqual(Math.floor(pid / 100), 0);
		assert.isDefined(out.names[pid]);
		assert.isDefined(out.pics[pid]);
	}
	assert.deepEqual(out.colors, ["#000000", "#ffffff", "#000000"]);
	const total = out.lineups.reduce(
		(sum: number, line: any) => sum + line.sec,
		0,
	);
	assert.isAbove(total, 35 * 60);

	const post = await load(lineups, {
		abbrev: "S0",
		tid,
		season: SEASON,
		playoffs: "playoffs",
	});
	assert.strictEqual(post.numGames, 0);
});

test("the college side's scores bar: the user's school, pro team or not", () => {
	g.setWithoutSavingToDB("userSid", 2);
	g.setWithoutSavingToDB("spectator", false);
	assert.strictEqual(sideBarSid(), 2);
	// A college-only league's too (its pro side keeps the pro bar).
	g.setWithoutSavingToDB("spectator", true);
	assert.strictEqual(sideBarSid(), 2);
	g.setWithoutSavingToDB("spectator", false);
	g.setWithoutSavingToDB("userSid", undefined as any);
	assert.isUndefined(sideBarSid());
});
