import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { putCollegeLine } from "../../test/college/collegeLines.ts";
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
import {
	loadSchools,
	toPlay,
	withCollegeRules,
} from "../core/collegeLevel/sim.ts";
import { playCollegeGame } from "../core/collegeLevel/simGame.ts";
import { schoolLineupAction } from "../core/collegeLevel/lineup.ts";
import GameSim from "../core/GameSim.basketball/index.ts";
import { schoolTid } from "../../common/college.ts";
import rotation from "./rotation.ts";
import draftTeamHistory from "./draftTeamHistory.ts";
import countries from "./countries.ts";
import most from "./most.ts";

// College stage 34: a school's Rotation page and the plan its games follow,
// Draft Team History's Your Teams for the schools a user coached, and
// Frivolities' Countries on the college side.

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
	// (Win shares as collegeLevel/advStats.ts writes them: a tenth of the
	// points here.)
	values.ows = values.pts! / 10;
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

// A school's roster of ten at S1, best first by pid.
const addRoster = async (sid: number, first: number) => {
	const pids = [];
	for (let i = 0; i < 10; i++) {
		const p = await addPlayer(first + i, sid);
		p.value = 80 - i;
		p.valueNoPot = 80 - i;
		await idb.cache.players.put(p);
		pids.push(p.pid);
	}
	return pids;
};

const coach = (sid: number) => {
	g.setWithoutSavingToDB("userSid", sid);
	g.setWithoutSavingToDB("collegeUserSids", [sid]);
};

test("a school's Rotation page shows its plan in halves, editable by its coach", async () => {
	g.setWithoutSavingToDB("rotationPlans", true);
	coach(1);
	const pids = await addRoster(1, 100);

	const data = await load(rotation, { abbrev: "S1", tid: schoolTid(1) });
	assert.isTrue(data.enabled);
	assert.isTrue(data.editable);
	assert.isTrue(data.auto);
	assert.strictEqual(data.numPeriods, 2);
	assert.strictEqual(data.periodLength, 20);
	assert.deepStrictEqual(
		data.players.map((p: any) => p.pid),
		pids,
	);
	// The coach's rotation: five on the floor all game.
	const minutes = new Map<number, number>();
	for (const stint of data.stints) {
		minutes.set(
			stint.pid,
			(minutes.get(stint.pid) ?? 0) + (stint.end - stint.start) * 20,
		);
	}
	assert.closeTo(
		[...minutes.values()].reduce((a, b) => a + b, 0),
		200,
		1e-6,
	);

	// His own plan: the 10th man starts both halves (and a stranger's stint
	// is dropped).
	const stints = [0, 1].flatMap((period) => [
		...[pids[9]!, ...pids.slice(1, 5)].map((pid) => ({
			pid,
			period,
			start: 0,
			end: 1,
		})),
		{ pid: 999, period, start: 0, end: 1 },
	]);
	await schoolLineupAction({
		type: "rotation",
		sid: 1,
		rotation: { auto: false, stints },
	});
	const after = await load(rotation, { abbrev: "S1", tid: schoolTid(1) });
	assert.isFalse(after.auto);
	assert.sameMembers(
		[...new Set(after.stints.map((stint: any) => stint.pid))],
		[pids[9], ...pids.slice(1, 5)],
	);

	// Another school's page: shown, not editable.
	await addRoster(2, 200);
	const other = await load(rotation, { abbrev: "S2", tid: schoolTid(2) });
	assert.isFalse(other.editable);
	assert.isTrue(other.auto);
});

test("a school's rotation page is off when the league doesn't run rotation plans", async () => {
	coach(1);
	await addRoster(1, 100);
	const data = await load(rotation, { abbrev: "S1", tid: schoolTid(1) });
	assert.isFalse(data.enabled);
	assert.isFalse(data.editable);
	await addRoster(2, 200);
	let error;
	try {
		await schoolLineupAction({
			type: "rotation",
			sid: 2,
			rotation: { auto: false, stints: [] },
		});
	} catch (error_) {
		error = error_;
	}
	assert.match(String(error), /Not your school/);
});

test("a college game follows its coach's plan when the league runs rotation plans", async () => {
	coach(1);
	const pids = await addRoster(1, 100);
	await addRoster(2, 200);
	// The best player planned out all game; the 10th man all game.
	const stints = [0, 1].flatMap((period) =>
		[pids[9]!, ...pids.slice(1, 5)].map((pid) => ({
			pid,
			period,
			start: 0,
			end: 1,
		})),
	);
	await schoolLineupAction({
		type: "rotation",
		sid: 1,
		rotation: { auto: false, stints },
	});
	const game = {
		gid: 1e7 + 1,
		day: 1,
		homeTid: schoolTid(1),
		awayTid: schoolTid(2),
	} as any;

	const minutesOf = async (plans: boolean) => {
		g.setWithoutSavingToDB("rotationPlans", plans);
		const loaded = await loadSchools([game]);
		const played = withCollegeRules(() =>
			playCollegeGame(GameSim as any, toPlay(game, loaded), 0),
		);
		const planned = new Set([pids[9]!, ...pids.slice(1, 5)]);
		let sum = 0;
		for (const p of played.team[0].player) {
			if (planned.has(p.id)) {
				sum += p.stat.min!;
			}
		}
		return sum;
	};

	// The planned five's minutes, of 200 (a plan is a guide: fatigue, fouls
	// and blowouts can overrule it).
	// Three games each.
	let followed = 0;
	let ignored = 0;
	for (let i = 0; i < 3; i++) {
		followed += (await minutesOf(true)) / 3;
		ignored += (await minutesOf(false)) / 3;
	}
	assert.isAbove(followed, 125);
	assert.isAbove(followed - ignored, 15);
});

test("Draft Team History's Your Teams lists the pros from the schools the user coached", async () => {
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON - 5);
	g.setWithoutSavingToDB("userSid", 2);
	g.setWithoutSavingToDB("userSidHistory", [
		{ start: SEASON - 4, sid: 1 },
		{ start: SEASON - 1, sid: 2 },
	]);
	const drafted = async (pid: number, sid: number, year: number, tid = 0) => {
		const p = await addPlayer(pid, sid, year - 2, { exit: "draft" });
		p.tid = tid;
		p.draft = { ...p.draft, year, round: 1, pick: pid, tid: 0, originalTid: 0 };
		await idb.cache.players.put(p);
	};
	// Left school 1 while he coached it; left school 1 after he moved on;
	// left school 2 while he coached it; declared but went undrafted.
	await drafted(1, 1, SEASON - 2);
	await drafted(2, 1, SEASON - 1);
	await drafted(3, 2, SEASON - 1);
	await drafted(4, 2, SEASON - 1, PLAYER.UNDRAFTED);

	const data = await load(draftTeamHistory, { team: "college_your_teams" });
	assert.isTrue(data.college);
	assert.sameMembers(
		data.players.map((p: any) => p.pid),
		[1, 3],
	);
});

test("Countries on the college side counts college players; the pro one only pros", async () => {
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON - 3);
	g.setWithoutSavingToDB("collegeHof", [2]);
	const from = async (pid: number, sid: number, country: string) => {
		const p = await addPlayer(pid, sid);
		p.born.loc = country;
		await idb.cache.players.put(p);
		return p;
	};
	await from(1, 1, "Canada");
	await addLine(1, 1, 20, { pts: 20 });
	const done = await from(2, 2, "Canada");
	done.tid = PLAYER.RETIRED;
	done.school.exit = "graduated";
	await idb.cache.players.put(done);
	await addLine(2, 2, 10, { pts: 10 }, SEASON - 1);
	await from(3, 3, "France");
	await addLine(3, 3, 10, { pts: 5 });
	// A pro from France who never played college.
	const pro: any = player.generate(0, 25, SEASON - 5, false, 0, {
		firstName: "P",
		lastName: "Pro",
	} as any);
	pro.pid = 9;
	pro.born.loc = "France";
	await idb.cache.players.put(pro);

	const data = await load(countries, { college: true });
	assert.isTrue(data.college);
	const byName = new Map(data.infos.map((row: any) => [row.name, row]));
	const canada: any = byName.get("Canada");
	assert.strictEqual(canada.numPlayers, 2);
	assert.strictEqual(canada.numActivePlayers, 1);
	assert.strictEqual(canada.numHof, 1);
	assert.strictEqual(canada.gp, 30);
	// Win shares, as the pro list.
	assert.strictEqual(data.displayStat, "ws");
	assert.strictEqual(canada.displayStat, (20 * 20 + 10 * 10) / 10);
	// The best by BBGM's measure, at his school.
	assert.strictEqual(canada.p.pid, 1);
	assert.strictEqual(canada.p.legacyTid, schoolTid(1));
	assert.strictEqual((byName.get("France") as any).numPlayers, 1);

	// The pro list: only the pro (the graduate and those still in school
	// never reached the pros).
	const pros = await load(countries, { college: false });
	assert.isFalse(pros.college);
	assert.deepStrictEqual(
		pros.infos.map((row: any) => [row.name, row.numPlayers]),
		[["France", 1]],
	);

	// A country's best college players.
	const list = await load(most, {
		type: "country",
		arg: "Canada",
		college: true,
	});
	assert.deepStrictEqual(
		list.players.map((p: any) => p.pid),
		[1, 2],
	);
	assert.strictEqual(list.title, "Best Players From Canada");
});
