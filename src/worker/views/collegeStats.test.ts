import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import { putCollegeLine } from "../../test/college/collegeLines.ts";
import * as fakeIndexedDB from "fake-indexeddb";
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
import teamStatsView from "./teamStats.ts";
import playerStatsView from "./playerStats.ts";
import leadersView from "./leaders.ts";
import { collegeAdvStats } from "../core/collegeLevel/advStats.ts";
import { newSchoolStatsRow } from "../core/collegeLevel/seasonRows.ts";
import { collegeLinesOf } from "../core/collegeLevel/stats.ts";

const viewArgs = {
	updateEvents: new Set(["firstRun"]) as any,
	prevInputs: undefined,
	prevOutput: {},
	conditions: {} as any,
};

// The pro Player Stats and League Leaders pages, on the college level.
const collegePlayerStats = async ({
	season,
	statType,
	tid,
}: {
	season: number;
	statType: "perGame" | "totals";
	tid: number | undefined;
}) =>
	(await playerStatsView.load({
		...viewArgs,
		inputs: {
			college: true,
			team: tid ?? "all",
			season,
			statType,
			playoffs: "regularSeason",
			seriesRound: undefined,
		},
	}))!;
const collegeLeaders = async ({
	season,
	statType,
}: {
	season: number;
	statType: "perGame";
}) =>
	(await leadersView.load({
		...viewArgs,
		inputs: { college: true, season, playoffs: "regularSeason", statType },
	}))!;

// The college level on the Player Stats, League Leaders and Team Stats
// pages (the first two the pro views, on the players' college rows).

const SEASON = 2026;

const IDB_GLOBALS = [
	"IDBCursor",
	"IDBCursorWithValue",
	"IDBDatabase",
	"IDBIndex",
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

const school = (sid: number) => ({
	sid,
	cid: 0,
	region: `Region${sid}`,
	name: `Name${sid}`,
	abbrev: `S${sid}`,
	colors: ["#000000", "#ffffff", "#000000"] as [string, string, string],
	state: "NY",
	prestige: 50,
	facilities: 50,
	pop: 1,
	stadiumCapacity: 10000,
});

const teamStats = (pts: number) =>
	COLLEGE_TEAM_STATS.map((key) =>
		key === "pts" ? pts : key === "fg" ? 30 : key === "fga" ? 60 : 10,
	);

const schoolSeason = (
	sid: number,
	gp: number,
	totals?: { pts: number; oppPts: number },
): LegacySchoolSeason => ({
	rid: legacyRid(SEASON, sid),
	sid,
	season: SEASON,
	cid: 0,
	gp,
	won: gp,
	lost: 0,
	wonConf: 0,
	lostConf: 0,
	wonHome: 0,
	lostHome: 0,
	wonAway: 0,
	lostAway: 0,
	pts: totals?.pts ?? 0,
	oppPts: totals?.oppPts ?? 0,
	streak: 0,
	prestige: 50,
	tourneyRoundsWon: -1,
	confTourneyRoundsWon: 0,
	...(totals
		? {
				stats: teamStats(totals.pts),
				oppStats: teamStats(totals.oppPts),
				overtimes: 0,
			}
		: {}),
});

// A player at a school who scored pts a game over gp games.
const addPlayer = async (pid: number, sid: number, gp: number, pts: number) => {
	const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
		firstName: "A",
		lastName: `B${pid}`,
	} as any);
	p.pid = pid;
	p.ratings.at(-1).season = SEASON;
	p.school = { sid, year0: SEASON - 1 };
	placeCollegePlayer(p, SEASON);
	await idb.cache.players.put(p);
	const values: Record<string, number> = { gp };
	for (const key of COLLEGE_BOX_STATS) {
		values[key] =
			key === "pts"
				? pts * gp
				: key === "min"
					? 30 * gp
					: key === "fg"
						? 4 * gp
						: key === "fga"
							? 9 * gp
							: gp;
	}
	await putCollegeLine({ pid, sid, season: SEASON, values });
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
	g.setWithoutSavingToDB("schoolInfoCache", [0, 1].map(school) as any);
	await resetCache({});
	for (const sid of [0, 1]) {
		await idb.cache.schools.put(school(sid));
	}
});

test("player stats: every school's players, or one school's, per game", async () => {
	await putLegacySchoolSeason(schoolSeason(0, 30));
	await putLegacySchoolSeason(schoolSeason(1, 30));
	await addPlayer(1, 0, 30, 20);
	await addPlayer(2, 1, 30, 10);
	await addPlayer(3, 1, 0, 0);

	const all = await collegePlayerStats({
		season: SEASON,
		statType: "perGame",
		tid: undefined,
	});
	assert.strictEqual(all.college, true);
	assert.deepStrictEqual(all.players.map((p) => p.pid).sort(), [1, 2]);
	const p1 = all.players.find((p) => p.pid === 1)!;
	assert.strictEqual(p1.stats.pts, 20);
	assert.strictEqual(p1.stats.tid, schoolTid(0));
	assert.strictEqual(p1.tid, schoolTid(0));
	assert.strictEqual(p1.abbrev, "S0");
	// Seasons he's played in college.
	assert.strictEqual(p1.experience, 1);

	const one = await collegePlayerStats({
		season: SEASON,
		statType: "totals",
		tid: schoolTid(1),
	});
	assert.deepStrictEqual(
		one.players.map((p) => p.pid),
		[2],
	);
	assert.strictEqual(one.players[0]!.stats.pts, 300);
});

test("leaders: qualified players only, best first", async () => {
	await putLegacySchoolSeason(schoolSeason(0, 30));
	await putLegacySchoolSeason(schoolSeason(1, 30));
	await addPlayer(1, 0, 30, 20);
	await addPlayer(2, 1, 30, 10);
	// Scores the most but played too few of his school's games.
	await addPlayer(3, 1, 5, 40);

	const { categories, college } = await collegeLeaders({
		season: SEASON,
		statType: "perGame",
	});
	assert.strictEqual(college, true);
	const pts = categories.find((cat) => cat.stat === "pts")!;
	assert.deepStrictEqual(
		pts.leaders.map((p) => p.pid),
		[1, 2],
	);
	assert.strictEqual(pts.leaders[0]!.tid, schoolTid(0));
	// Every board, advanced ones too, as the pro page.
	assert.isDefined(categories.find((cat) => cat.stat === "ws"));
	assert.isDefined(categories.find((cat) => cat.stat === "per"));
});

test("team stats: the pro view reads schools' team stats rows", async () => {
	await putLegacySchoolSeason(schoolSeason(0, 2, { pts: 160, oppPts: 140 }));
	await addPlayer(1, 0, 2, 20);

	const load = (teamOpponent: string) =>
		teamStatsView.load({
			inputs: {
				college: true,
				season: SEASON,
				teamOpponent,
				playoffs: "regularSeason",
			},
			updateEvents: new Set(["firstRun"]),
			prevInputs: undefined,
			prevOutput: {},
			conditions: {} as any,
		} as any) as any;

	const team = await load("team");
	assert.strictEqual(team.college, true);
	const t0 = team.teams.find((t: any) => t.tid === schoolTid(0))!;
	assert.strictEqual(t0.stats.pts, 80);
	assert.strictEqual(t0.stats.mov, 10);
	assert.strictEqual(
		t0.seasonAttrs.avgAge,
		SEASON - (await idb.cache.players.get(1))!.born.year,
	);

	const opp = await load("opponent");
	const o0 = opp.teams.find((t: any) => t.tid === schoolTid(0))!;
	assert.strictEqual(o0.stats.oppPts, 70);

	const adv = await load("advanced");
	const a0 = adv.teams.find((t: any) => t.tid === schoolTid(0))!;
	// Possessions per 40 minutes (a college game's length).
	assert.isTrue(a0.stats.pace > 0);
	assert.isDefined(adv.averages);
});

test("advanced stats: PER and the rest on college lines, by the pro math over 40 minute games", async () => {
	// Two schools, ten games, five players each splitting everything evenly.
	const totals: Record<string, number> = {
		gp: 10,
		min: 2000,
		fg: 280,
		fga: 600,
		tp: 70,
		tpa: 200,
		ft: 140,
		fta: 200,
		orb: 100,
		drb: 250,
		ast: 150,
		tov: 120,
		stl: 70,
		blk: 35,
		pf: 180,
		pts: 770,
	};
	for (const sid of [0, 1]) {
		const row: any = newSchoolStatsRow(sid, SEASON, false);
		for (const [key, value] of Object.entries(totals)) {
			row[key] = value;
			if (key !== "gp" && key !== "min") {
				row[`opp${key.charAt(0).toUpperCase()}${key.slice(1)}`] = value;
			}
		}
		await idb.cache.teamStats.put(row);
	}
	const players = [];
	for (let pid = 1; pid <= 10; pid++) {
		const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
			firstName: "A",
			lastName: `B${pid}`,
		} as any);
		p.pid = pid;
		p.school = { sid: pid <= 5 ? 0 : 1, year0: SEASON - 1 };
		placeCollegePlayer(p, SEASON);
		await idb.cache.players.put(p);
		const values: Record<string, number> = { gp: 10 };
		for (const [key, value] of Object.entries(totals)) {
			if (key !== "gp") {
				values[key] = value / 5;
			}
		}
		values.trb = values.orb! + values.drb!;
		await putCollegeLine({ pid, sid: p.school.sid, season: SEASON, values });
		players.push((await idb.cache.players.get(pid))!);
	}

	await collegeAdvStats(SEASON, players);

	for (const p of players) {
		const ps: any = p.stats.at(-1);
		// Everyone average: PER 15, as the pro scale puts the average.
		assert.closeTo(ps.per, 15, 1e-6);
		assert.isTrue(Number.isFinite(ps.ows) && Number.isFinite(ps.dws));
		assert.isTrue(Number.isFinite(ps.ortg) && ps.ortg > 0);
		assert.isTrue(Number.isFinite(ps.obpm) && Number.isFinite(ps.dbpm));
	}
	// The line the college pages read carries it.
	assert.closeTo(collegeLinesOf(players[0]!)[0]!.per!, 15, 1e-6);
});
