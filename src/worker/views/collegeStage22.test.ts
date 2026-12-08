import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import { collegePlayoffKey } from "../../common/collegePlayoffSeries.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import {
	madeUpAdvanced,
	putCollegeLine,
} from "../../test/college/collegeLines.ts";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../common/constants.ts";
import { isCollegeEvent, schoolTid } from "../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	type LegacySchoolSeason,
} from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import {
	addCollegeMop,
	doCollegeAwards,
	updateCollegeAwards,
} from "../core/collegeLevel/awards.ts";
import history from "./history.ts";
import editAwardWinners from "./editAwardWinners.ts";
import milestoneWatch from "./milestoneWatch.ts";
import { getPlayer } from "./comparePlayers.ts";
import draftTeamHistory from "./draftTeamHistory.ts";

// College stage 22: award news, conference tournament MVPs, Edit Award
// Winners, a school's Draft Team History, college lines in Compare Players,
// Milestone Watch for college careers.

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
	// (PER, as the advanced stats keep it on the row.)
	per?: number,
) => {
	const line: Line = { min: 30, gs: 1, fg: 4, fga: 9, ...perGame };
	const values: Record<string, number> = { gp };
	for (const key of COLLEGE_BOX_STATS) {
		values[key] = (line[key] ?? 0) * gp;
	}
	Object.assign(values, madeUpAdvanced(values));
	if (per !== undefined) {
		values.per = per;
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

const awardOf = (row: any, shortName: string, cid?: number) =>
	row.awards.find(
		(a: any) =>
			a.shortName === shortName &&
			(cid === undefined ? !a.group : a.group?.cid === cid),
	);

test("awards are news, as the pros' are", async () => {
	await addSeason();
	await doCollegeAwards(SEASON);
	// (BBGM's award news, awards/awardsByPlayer.ts.)
	const events = (await idb.cache.events.getAll()).filter(
		(e) => e.type === "award",
	);
	const poy = events.find((e) =>
		e.text!.includes("won the College Player of the Year award"),
	)!;
	const winner = awardOf((await idb.merged.awards.getCollege(SEASON))!, "POY")
		.winner[0];
	assert.ok(poy);
	assert.deepStrictEqual(poy.pids, [winner.pid]);
	assert.deepStrictEqual(poy.tids, [winner.tid]);
	assert.strictEqual(poy.score, 20);
	const text = poy.text!;
	assert.include(
		text,
		`A B${winner.pid}</a> (<a href="/l/0/roster/S${winner.pid % 4}_${winner.tid}/${SEASON}">S${winner.pid % 4}</a>) won the College Player of the Year award.`,
	);

	const team = events.find((e) =>
		e.text!.includes("made the 1st Team All-America."),
	)!;
	assert.strictEqual(team.score, 10);
	// An all-conference team is no news, a conference's player of the year
	// some.
	assert.strictEqual(
		events.find((e) => e.text!.includes("made the All-E Team."))!.score,
		0,
	);
	assert.strictEqual(
		events.find((e) => e.text!.includes("won the E Player of the Year award."))!
			.score,
		10,
	);
	// (The college side's news, not the pros'.)
	assert.isTrue(events.every((e) => isCollegeEvent(e)));
	// One for every award on the players' lists.
	let numAwards = 0;
	for (const p of await idb.cache.players.getAllWithSchools()) {
		numAwards += p.awards.length;
	}
	assert.strictEqual(events.length, numAwards);
});

test("conference tournament MVPs join the season summary after the MOP", async () => {
	await addSeason();
	await doCollegeAwards(SEASON);
	const mvp = { score: 40, pts: 20, trb: 6, ast: 4 };
	await addCollegeMop(SEASON, { ...mvp, pid: 7, sid: 3 }, 1);
	await addCollegeMop(SEASON, { ...mvp, pid: 4, sid: 0 }, 0);
	await addCollegeMop(SEASON, { ...mvp, pid: 1, sid: 1 });
	// Played again: replaced, not added.
	await addCollegeMop(SEASON, { ...mvp, pid: 8, sid: 0 }, 0);

	const row = (await idb.merged.awards.getCollege(SEASON))!;
	assert.strictEqual(awardOf(row, "CTMVP", 0).winner[0].pid, 8);
	assert.strictEqual(
		row.awards.filter((a) => a.shortName === "CTMVP").length,
		2,
	);

	// (The pro Season Summary on the college side, once the national title
	// game is played.)
	await idb.cache.playoffSeries.put({
		season: collegePlayoffKey(SEASON, 0),
		currentRound: 0,
		series: [],
		college: {
			season: SEASON,
			kind: "ncaa",
			name: "National Tournament",
			champion: schoolTid(1),
		},
	});
	const out: any = await (history as any).load({
		inputs: { season: SEASON, college: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
	assert.deepStrictEqual(
		out.awards.individualAwardsPlayoffs.map((a: any) => [a.name, a.winner.pid]),
		[
			["Most Outstanding Player", 1],
			["Conference Tournament MVP", 8],
			["Conference Tournament MVP", 7],
		],
	);
	// (Still given once a season.)
	await doCollegeAwards(SEASON);
	assert.strictEqual(
		(await idb.merged.awards.getCollege(SEASON))!.awards.filter(
			(a) => a.shortName === "POY",
		).length,
		1,
	);
});

test("Edit Award Winners: players to pick from, and a new winner swapped in", async () => {
	await addSeason();
	await doCollegeAwards(SEASON);
	await addCollegeMop(SEASON, {
		pid: 2,
		sid: 2,
		score: 40,
		pts: 20,
		trb: 6,
		ast: 4,
	});

	g.setWithoutSavingToDB("godMode", true);
	// The pro Edit Award Winners view, on the college side.
	const page: any = await (editAwardWinners as any).load({
		inputs: { season: SEASON, college: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
	assert.strictEqual(page.college, true);
	assert.strictEqual(page.players.length, 14);
	const p5 = page.players.find((p: any) => p.pid === 5);
	assert.strictEqual(p5.currentStats.regularSeason.pts, 25);
	assert.strictEqual(p5.lastTid, schoolTid(1));
	assert.strictEqual(page.abbrevsByTid[schoolTid(3)], "S3");
	assert.strictEqual(page.confs[1].name, "West Conference");

	const awards = structuredClone(page.awards);
	const poy = awardOf({ awards }, "POY");
	const oldPid = poy.winner[0].pid;
	assert.notStrictEqual(oldPid, 5);
	poy.winner[0] = { pid: 5, tid: schoolTid(1) };
	const mop = awardOf({ awards }, "MOP");
	mop.winner[0] = { pid: 6, tid: schoolTid(2) };
	await updateCollegeAwards(SEASON, awards);

	const types = async (pid: number) =>
		(await idb.cache.players.get(pid))!.awards.map((a) => a.type);
	assert.notInclude(await types(oldPid), "College Player of the Year");
	assert.include(await types(oldPid), "First Team All-America");
	assert.include(await types(5), "College Player of the Year");
	assert.include(await types(6), "National Tournament Most Outstanding Player");
	assert.notInclude(
		await types(2),
		"National Tournament Most Outstanding Player",
	);
	assert.strictEqual(
		awardOf(await idb.merged.awards.getCollege(SEASON), "POY").winner[0].pid,
		5,
	);
	// News for the new winners only.
	const news = (await idb.cache.events.getAll()).filter(
		(e) =>
			e.type === "award" &&
			e.text!.includes("won the College Player of the Year award"),
	);
	assert.deepStrictEqual(
		news.map((e) => e.pids![0]),
		[oldPid, 5],
	);
});

test("Draft Team History: the pros a school produced", async () => {
	const drafted = await addPlayer(1, 0);
	drafted.tid = 0;
	drafted.school.exit = "draft";
	drafted.draft = { ...drafted.draft, year: SEASON, round: 1, pick: 3, tid: 0 };
	await idb.cache.players.put(drafted);
	const undrafted = await addPlayer(2, 0);
	undrafted.tid = PLAYER.FREE_AGENT;
	undrafted.school.exit = "draft";
	undrafted.draft = { ...undrafted.draft, year: SEASON, round: 0, pick: 0 };
	await idb.cache.players.put(undrafted);
	// Graduated, another school, still in school.
	const graduated = await addPlayer(3, 0);
	graduated.tid = PLAYER.RETIRED;
	graduated.school.exit = "graduated";
	await idb.cache.players.put(graduated);
	const other = await addPlayer(4, 1);
	other.tid = 1;
	other.school.exit = "draft";
	await idb.cache.players.put(other);
	await addPlayer(5, 0);

	const out: any = await draftTeamHistory.load({
		inputs: { team: schoolTid(0) },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	} as any);
	assert.deepStrictEqual(out.players.map((p: any) => p.pid).sort(), [1, 2]);
	assert.strictEqual(out.college, true);
	assert.strictEqual(out.tid, schoolTid(0));
});

test("Compare Players: a season's college line and the college career", async () => {
	await addPlayer(1, 0, SEASON - 1);
	await addLine(
		1,
		0,
		30,
		{ pts: 10, drb: 4, ast: 2, fg: 4, fga: 9 },
		SEASON - 1,
	);
	await addLine(
		1,
		2,
		10,
		{ pts: 20, drb: 6, ast: 3, fg: 8, fga: 15 },
		SEASON,
		21.5,
	);

	// (BBGM's player.format on his college lines.)
	const pRaw = (await idb.merged.players.get(1))!;
	const stats = ["gp", "pts", "trb", "fgp", "per"] as any;
	const entry = await getPlayer(pRaw, SEASON, "college", stats);
	const season = entry!.stats as any;
	assert.strictEqual(season.gp, 10);
	assert.strictEqual(season.pts, 20);
	assert.strictEqual(season.trb, 6);
	assert.closeTo(season.per, 21.5, 1e-9);

	const career = (await getPlayer(pRaw, "career", "college", stats))!
		.stats as any;
	assert.strictEqual(career.gp, 40);
	assert.closeTo(career.pts, (10 * 30 + 20 * 10) / 40, 1e-9);
	assert.closeTo(
		career.fgp,
		(100 * (4 * 30 + 8 * 10)) / (9 * 30 + 15 * 10),
		1e-9,
	);
});

test("Milestone Watch: college careers", async () => {
	// Six seasons of history: a long-gone record holder, and a senior near
	// 2,000 points still in school.
	const old = await addPlayer(1, 0, SEASON - 7);
	old.tid = PLAYER.RETIRED;
	old.school.exit = "graduated";
	await idb.cache.players.put(old);
	for (let s = SEASON - 7; s <= SEASON - 4; s++) {
		await addLine(1, 0, 30, { pts: 20, drb: 5, ast: 3 }, s);
	}
	await addPlayer(9, 3, SEASON - 6);
	for (let s = SEASON - 6; s <= SEASON - 2; s++) {
		await addLine(9, 3, 30, { pts: 5 }, s);
	}
	await addPlayer(2, 1, SEASON - 3);
	for (let s = SEASON - 3; s < SEASON; s++) {
		await addLine(2, 1, 30, { pts: 20, drb: 4, ast: 2 }, s);
	}
	// 1,800 + 20 games of 9.5 = 1,990: one game from 2,000.
	await addLine(2, 1, 20, { pts: 9.5, drb: 4, ast: 2 });
	await putLegacySchoolSeason(schoolSeason(1, 12, 8));

	const out: any = await milestoneWatch.load({
		inputs: { college: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	} as any);
	assert.strictEqual(out.college, true);
	const pts = out.round.find(
		(row: any) => row.pid === 2 && row.stat === "pts",
	)!;
	assert.strictEqual(pts.mark, 2000);
	assert.strictEqual(pts.games, 2);
	assert.strictEqual(pts.name, "A B2");
	assert.strictEqual(pts.tid, schoolTid(1));
	assert.strictEqual(out.schoolTags[schoolTid(1)]!.abbrev, "S1");
	// Climbing the list: 2nd, behind the record holder.
	const ladder = out.chase.find((c: any) => c.stat === "pts")!.rows[0]!;
	assert.strictEqual(ladder.pid, 2);
	assert.strictEqual(ladder.rank, 2);
	assert.strictEqual(ladder.next!.pid, 1);
	assert.strictEqual(ladder.next!.name, "A B1");
	assert.strictEqual(ladder.next!.total, 2400);
});
