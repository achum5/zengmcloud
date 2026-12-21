import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
	putLegacySchoolSeasonInDb,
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

import { schoolTid } from "../../common/college.ts";
import roster from "./roster.ts";
import teamHistory from "./teamHistory.ts";
import rotation from "./rotation.ts";
import teamFinances from "./teamFinances.ts";

// College -> pro conversion step 6: a school's Roster, Rotation and Team
// History are the pro views themselves (no college copies), reading the
// school's players, lines and season rows as a team's.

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

test("roster: a school's players now, in its lineup's order, NIL as payroll", async () => {
	await addPlayer(1, 0, SEASON - 1, { nil: 300 });
	await addLine(1, 0, 20, { pts: 20 });
	await addPlayer(2, 0, SEASON, { nil: 100, recruited: true, stars: 4 });
	await addLine(2, 0, 20, { pts: 8 });
	// Next season's signee: not on the roster yet. Another school's player.
	await addPlayer(3, 0, SEASON + 1);
	await addPlayer(4, 1);

	const data = await load(roster, {
		season: SEASON,
		tid: schoolTid(0),
		playoffs: "regularSeason",
	});
	assert.deepEqual(data.players.map((p: any) => p.pid).sort(), [1, 2]);
	const p1 = data.players.find((p: any) => p.pid === 1);
	assert.strictEqual(p1.tid, schoolTid(0));
	assert.closeTo(p1.stats.pts, 20, 1e-9);
	assert.strictEqual(p1.nil, 300);
	assert.strictEqual(p1.collegeYear0, SEASON - 1);
	const p2 = data.players.find((p: any) => p.pid === 2);
	assert.match(
		p2.latestTransaction,
		/Signed out of high school in 2030 \(4★\)/,
	);
	assert.strictEqual(data.payroll, 400);
	assert.strictEqual(data.t.region, "Region0");
	assert.strictEqual(data.t.seasonAttrs.won, 28);
	assert.strictEqual(data.t.roundsWonText, "national champions");
	assert.strictEqual(data.conf.name, "East Conference");
	// First of the two in its conference.
	assert.strictEqual(data.t.rank, 1);
	assert.isTrue(data.playoffsByConf);
	assert.isFalse(data.showTradeFor);
	assert.isFalse(data.showRelease);
	assert.strictEqual(data.teamOvr.type, "hidden");
	assert.isFalse(data.editable);
});

// A ratings row for an earlier season too, as a college player has one a
// season.
const addPastPlayer = async (pid: number, sid: number, season: number) => {
	const p = await addPlayer(pid, sid, season - 2);
	p.ratings.unshift({ ...p.ratings.at(-1), season });
	await idb.cache.players.put(p);
};

test("roster: a past season is the players with a line for the school then", async () => {
	await addPastPlayer(1, 0, SEASON - 1);
	await addLine(1, 0, 10, { pts: 15 }, SEASON - 1);
	await addPastPlayer(2, 1, SEASON - 1);
	await addLine(2, 1, 10, { pts: 9 }, SEASON - 1);

	const data = await load(roster, {
		season: SEASON - 1,
		tid: schoolTid(0),
		playoffs: "regularSeason",
	});
	assert.deepEqual(
		data.players.map((p: any) => p.pid),
		[1],
	);
	assert.closeTo(data.players[0].stats.pts, 15, 1e-9);
});

test("roster + rotation: the user's school is his to set", async () => {
	g.setWithoutSavingToDB("userSid", 0);
	g.setWithoutSavingToDB("collegeUserSids", [0]);
	g.setWithoutSavingToDB("rotationPlans", true);
	for (const pid of [1, 2, 3, 4, 5, 6]) {
		await addPlayer(pid, 0);
	}
	const data = await load(roster, {
		season: SEASON,
		tid: schoolTid(0),
		playoffs: "regularSeason",
	});
	assert.isTrue(data.editable);
	assert.isTrue(data.collegeInfo.lineup);
	assert.strictEqual(data.maxRosterSize, 15);

	const plan = await load(rotation, { abbrev: "S0", tid: schoolTid(0) });
	assert.isTrue(plan.editable);
	assert.strictEqual(plan.numPeriods, 2);
	assert.strictEqual(plan.periodLength, 20);
	assert.strictEqual(plan.players.length, 6);

	const other = await load(rotation, { abbrev: "S1", tid: schoolTid(1) });
	assert.isFalse(other.editable);
});

test("team history: a school's seasons, titles and players", async () => {
	await putLegacySchoolSeasonInDb(schoolSeason(0, 20, 10, SEASON - 1, 2));
	await addPlayer(1, 0, SEASON - 2);
	await addLine(1, 0, 30, { pts: 10 }, SEASON - 1);
	await addLine(1, 0, 30, { pts: 20 }, SEASON);
	await addPlayer(2, 1, SEASON - 2);
	await addLine(2, 1, 30, { pts: 20 }, SEASON);

	const data = await load(teamHistory, { tid: schoolTid(0) });
	assert.deepEqual(
		data.history.map((row: any) => [row.season, row.roundsWonText]),
		[
			[SEASON, "national champions"],
			[SEASON - 1, "made regional semifinals"],
		],
	);
	assert.strictEqual(data.championships, 1);
	assert.strictEqual(data.totalWon, 48);
	assert.deepEqual(
		data.players.map((p: any) => p.pid),
		[1],
	);
	const p = data.players[0];
	assert.strictEqual(p.careerStats.gp, 60);
	assert.closeTo(p.careerStats.pts, 15, 1e-9);
	assert.strictEqual(p.numRings, 1);
	assert.strictEqual(p.tid, schoolTid(0));
	assert.strictEqual(data.school.secondName, "Invitational");
});

test("team history: a School Info file's round names", async () => {
	g.setWithoutSavingToDB("collegeTourneyName", "NCAA Tournament");
	g.setWithoutSavingToDB("collegeTourneyNames", {
		rounds: {
			national: [
				"National Championship",
				"Final Four",
				"Elite Eight",
				"Sweet 16",
				"Second Round",
				"First Round",
				"Opening Round",
			],
		},
	});
	await putLegacySchoolSeasonInDb(schoolSeason(0, 20, 10, SEASON - 1, 2));
	await putLegacySchoolSeasonInDb(schoolSeason(0, 19, 11, SEASON - 2, 0));
	await putLegacySchoolSeasonInDb(schoolSeason(0, 25, 8, SEASON - 3, 4));

	const words = async (sid: number) =>
		(await load(teamHistory, { tid: schoolTid(sid) })).history.map(
			(row: any) => [row.season, row.roundsWonText],
		);
	assert.deepEqual(await words(0), [
		[SEASON, "national champions"],
		[SEASON - 1, "made Sweet 16"],
		[SEASON - 2, "made NCAA Tournament"],
		[SEASON - 3, "made Final Four"],
	]);
	assert.deepEqual(await words(1), [[SEASON, "made National Championship"]]);
});

test("team finances: a school's NIL deals as contracts, offers as projected", async () => {
	g.setWithoutSavingToDB("userSid", 0);
	g.setWithoutSavingToDB("collegeUserSids", [0]);
	g.setWithoutSavingToDB("budget", true);
	await addPlayer(1, 0, SEASON - 1, { nil: 300 });
	// Signed out of high school for next season.
	await addPlayer(2, 0, SEASON + 1, { nil: 150 });
	// Another school's player.
	await addPlayer(3, 1, SEASON - 1, { nil: 500 });
	// A recruit with an offer out from this school.
	const recruit = await addPlayer(4, 0);
	delete recruit.school;
	recruit.recruit = { coached: { 0: { offer: 80 } } };
	await idb.cache.players.put(recruit);

	const data = await load(teamFinances, { tid: schoolTid(0), show: "10" });
	assert.strictEqual(data.payroll, 0.3);
	assert.deepEqual(data.salariesSeasons, [SEASON, SEASON + 1]);
	assert.deepEqual(data.draftPicks, []);
	const byPid = new Map(data.contracts.map((c: any) => [c.pid, c]));
	assert.deepEqual([...byPid.keys()].sort(), [1, 2, 4]);
	assert.deepEqual((byPid.get(1) as any).amounts, [0.3]);
	assert.deepEqual((byPid.get(2) as any).amounts, [undefined, 0.15]);
	assert.deepEqual((byPid.get(4) as any).amountsProjected, [undefined, 0.08]);
	assert.deepEqual(data.contractTotals, [0.3, 0.15]);
	assert.isTrue(data.barData[0].champ);
	assert.closeTo(data.barData[0].hype, 0.5, 1e-9);
	assert.strictEqual(data.school.editable, true);
	assert.closeTo(data.school.committed, 0.23, 1e-9);
	assert.isAbove(data.school.nilBudget, 0);
	assert.strictEqual(data.t.budget.ticketPrice > 0, true);
	assert.strictEqual(data.otherTeamTicketPrices.length, 3);
	assert.isUndefined(data.plan);

	const pro = await load(teamFinances, { tid: schoolTid(1), show: "10" });
	assert.isFalse(pro.school.editable);
	assert.deepEqual(pro.contractTotals, [0.5, 0]);
});

test("team finances: a school's returners' asks as next season's projected NIL, the coach's plan", async () => {
	g.setWithoutSavingToDB("userSid", 0);
	g.setWithoutSavingToDB("collegeUserSids", [0]);
	await addPlayer(1, 0, SEASON - 1, { nil: 300 });
	// A fifth-year: no next season.
	await addPlayer(2, 0, SEASON - 4, { nil: 400 });
	// Let go on Stay or Leave / paid there.
	const walked = await addPlayer(3, 0, SEASON - 1, { nil: 200 });
	const paid = await addPlayer(5, 0, SEASON - 1, { nil: 250 });
	const recruit = await addPlayer(4, 0);
	delete recruit.school;
	recruit.recruit = { coached: { 0: { offer: 80 } } };
	await idb.cache.players.put(recruit);

	const before = await load(teamFinances, { tid: schoolTid(0), show: "10" });
	const byPid = new Map(before.contracts.map((c: any) => [c.pid, c]));
	for (const pid of [1, 3, 5]) {
		const c: any = byPid.get(pid);
		assert.isUndefined(c.amountsProjected[0]);
		assert.isAbove(c.amountsProjected[1], 0, `pid ${pid}`);
		assert.isFalse(c.offered);
	}
	assert.deepEqual((byPid.get(2) as any).amountsProjected, [
		undefined,
		undefined,
	]);
	assert.isTrue((byPid.get(4) as any).offered);

	// Stay or Leave open: his ask; none for one let go; paid is signed.
	g.setWithoutSavingToDB("collegeStayOpen", SEASON);
	const stay = (ask: number, extra = {}) => ({
		season: SEASON,
		ask,
		risk: 0.1,
		reasons: [],
		roll: 0.5,
		...extra,
	});
	(await idb.cache.players.get(1))!.stay = stay(345);
	walked.stay = stay(210, { walk: true });
	paid.stay = stay(260, { offer: 270, answer: "yes" });
	await idb.cache.players.put(walked);
	await idb.cache.players.put(paid);
	const open = await load(teamFinances, { tid: schoolTid(0), show: "10" });
	const openByPid = new Map(open.contracts.map((c: any) => [c.pid, c]));
	assert.deepEqual((openByPid.get(1) as any).amountsProjected, [
		undefined,
		0.345,
	]);
	assert.deepEqual((openByPid.get(3) as any).amountsProjected, [
		undefined,
		undefined,
	]);
	assert.deepEqual((openByPid.get(5) as any).amounts, [0.25, 0.27]);
	assert.deepEqual((openByPid.get(5) as any).amountsProjected, [
		undefined,
		undefined,
	]);

	// The coach's plan comes back for his school only.
	const plan = { droppedPids: [4], keptPids: [1], keptDpids: [] };
	g.setWithoutSavingToDB("teamFinancesPlan", { [schoolTid(0)]: plan });
	const mine = await load(teamFinances, { tid: schoolTid(0), show: "10" });
	assert.deepEqual(mine.plan, plan);
	g.setWithoutSavingToDB("userSid", 1);
	const notMine = await load(teamFinances, { tid: schoolTid(0), show: "10" });
	assert.isUndefined(notMine.plan);
	assert.isFalse(notMine.school.editable);
});
