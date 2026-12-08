import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import {
	COLLEGE_TEAM_STATS,
	type LegacySchoolSeason,
} from "../../../common/collegeTypes.ts";
import { schoolTid } from "../../../common/college.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../../test/college/schoolSeasons.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { STORES } from "../../db/Cache.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { placeCollegePlayer } from "./players.ts";
import { loadSchools } from "./sim.ts";

// College games load their schools with BBGM's own team loading
// (game/loadTeams.ts, team/checkRosterSizes.ts): a coached school's Play
// Through Injuries and playing time are its coach's, a postseason game is a
// playoff game, and rosters are kept within the college's limits.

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
	pop: 1.5,
	stadiumCapacity: 10000,
});

const schoolSeason = (sid: number): LegacySchoolSeason => ({
	rid: legacyRid(SEASON, sid),
	sid,
	season: SEASON,
	cid: 0,
	gp: 0,
	won: 0,
	lost: 0,
	wonConf: 0,
	lostConf: 0,
	wonHome: 0,
	lostHome: 0,
	wonAway: 0,
	lostAway: 0,
	pts: 0,
	oppPts: 0,
	stats: COLLEGE_TEAM_STATS.map(() => 0),
	oppStats: COLLEGE_TEAM_STATS.map(() => 0),
	overtimes: 0,
	streak: 0,
	prestige: 50,
	tourneyRoundsWon: -1,
	confTourneyRoundsWon: 0,
});

// A school's roster of n, best first by pid.
const addRoster = async (sid: number, first: number, n: number) => {
	const pids = [];
	for (let i = 0; i < n; i++) {
		const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
			firstName: "A",
			lastName: `B${first + i}`,
		} as any);
		p.pid = first + i;
		p.ratings.at(-1).season = SEASON;
		p.school = { sid, year0: SEASON - 1 };
		placeCollegePlayer(p, SEASON);
		p.awards = [];
		p.value = 80 - i;
		p.valueNoPot = 80 - i;
		p.rosterOrder = i;
		await idb.cache.players.put(p);
		pids.push(p.pid);
	}
	return pids;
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
	g.setWithoutSavingToDB("schoolInfoCache", [0, 1].map(school) as any);
	g.setWithoutSavingToDB("collegeConfs", [
		{ cid: 0, name: "East Conference", abbrev: "E", tier: 1 },
	] as any);
	await resetCache({});
	for (const sid of [0, 1]) {
		await idb.cache.schools.put(school(sid));
		await putLegacySchoolSeason(schoolSeason(sid));
	}
});

const game = (kind: string) =>
	({
		gid: 1e7 + 1,
		day: 1,
		kind,
		homeTid: schoolTid(0),
		awayTid: schoolTid(1),
	}) as any;

const hurt = async (pid: number, gamesRemaining: number) => {
	const p = (await idb.cache.players.get(pid))!;
	p.injury = { type: "Sprained Ankle", gamesRemaining };
	await idb.cache.players.put(p);
};

const loadedPlayer = (loaded: Map<number, any>, sid: number, pid: number) =>
	loaded.get(sid).player.find((p: any) => p.id === pid);

test("a coached school plays through injuries as its coach set it, a computer school by BBGM's default", async () => {
	const [star0] = await addRoster(0, 100, 13);
	const [star1] = await addRoster(1, 200, 13);
	await hurt(star0!, 2);
	await hurt(star1!, 2);
	g.setWithoutSavingToDB("userSid", 0);
	g.setWithoutSavingToDB("collegeUserSids", [0]);
	const s0 = (await idb.cache.schools.get(0))!;
	s0.playThroughInjuries = [2, 2];
	await idb.cache.schools.put(s0);
	const s1 = (await idb.cache.schools.get(1))!;
	s1.playThroughInjuries = [2, 2];
	await idb.cache.schools.put(s1);

	const loaded = await loadSchools([game("reg")]);
	assert.isFalse(loadedPlayer(loaded, 0, star0!).injured);
	assert.isTrue(loadedPlayer(loaded, 0, star0!).injury.playingThrough);
	// (Not coached: its own setting is the computer's default, 0 in the
	// regular season.)
	assert.isTrue(loadedPlayer(loaded, 1, star1!).injured);

	// Handed to the computer: the default.
	s0.recruiting = { auto: true } as any;
	await idb.cache.schools.put(s0);
	const auto = await loadSchools([game("reg")]);
	assert.isTrue(loadedPlayer(auto, 0, star0!).injured);
});

test("a postseason game is a playoff game: BBGM's playoff default plays a man with a few games left", async () => {
	const [star0] = await addRoster(0, 100, 13);
	await addRoster(1, 200, 13);
	await hurt(star0!, 3);

	const regular = await loadSchools([game("conf")]);
	assert.isTrue(loadedPlayer(regular, 0, star0!).injured);

	for (const kind of ["confTourney", "ncaa", "nit"]) {
		const postseason = await loadSchools([game(kind)]);
		assert.isFalse(loadedPlayer(postseason, 0, star0!).injured, kind);
	}
});

test("playing time is the coach's at his school, 1 at a computer school", async () => {
	const [, second0] = await addRoster(0, 100, 13);
	const [, second1] = await addRoster(1, 200, 13);
	for (const pid of [second0!, second1!]) {
		const p = (await idb.cache.players.get(pid))!;
		p.ptModifier = 0.75;
		await idb.cache.players.put(p);
	}
	g.setWithoutSavingToDB("userSid", 0);
	g.setWithoutSavingToDB("collegeUserSids", [0]);

	const loaded = await loadSchools([game("reg")]);
	assert.strictEqual(loadedPlayer(loaded, 0, second0!).ptModifier, 0.75);
	assert.strictEqual(loadedPlayer(loaded, 1, second1!).ptModifier, 1);
});

test("rosters are kept within the college limits before a game: walk-ons to 13, the least valued over 15 quit", async () => {
	const big = await addRoster(0, 100, 17);
	await addRoster(1, 200, 11);

	const loaded = await loadSchools([game("reg")]);

	const roster0 = await idb.cache.players.indexGetAll(
		"playersByTid",
		schoolTid(0),
	);
	assert.strictEqual(roster0.length, 15);
	for (const pid of big.slice(15)) {
		const p = (await idb.cache.players.get(pid))!;
		assert.strictEqual(p.tid, PLAYER.RETIRED);
		assert.strictEqual(p.school?.exit, "quit");
	}

	const roster1 = await idb.cache.players.indexGetAll(
		"playersByTid",
		schoolTid(1),
	);
	assert.strictEqual(roster1.length, 13);
	const walkOns = roster1.filter((p) => p.pid >= 211 || p.pid < 200);
	assert.strictEqual(walkOns.length, 2);
	for (const p of walkOns) {
		assert.strictEqual(p.school?.sid, 1);
		assert.strictEqual(p.school?.year0, SEASON);
	}
	// Each in the news, as BBGM's signings and releases are.
	const events = await idb.cache.events.getAll();
	for (const p of walkOns) {
		const signed = events.find(
			(e) => e.type === "freeAgent" && e.pids.includes(p.pid),
		);
		assert.isTrue(
			signed?.type === "freeAgent" && !!signed.college?.walkOn,
			"walk-on signed",
		);
	}
	for (const pid of big.slice(15)) {
		const released = events.find(
			(e) => e.type === "release" && e.pids?.includes(pid),
		);
		assert.match(released?.text ?? "", / released /);
	}
	assert.strictEqual((loaded.get(0) as any).player.length, 15);
	assert.strictEqual((loaded.get(1) as any).player.length, 13);
});

test("a computer school's roster is sorted before a regular season game, not in its postseason", async () => {
	const pids = await addRoster(0, 100, 13);
	await addRoster(1, 200, 13);
	// The best player last.
	const best = (await idb.cache.players.get(pids[0]!))!;
	best.rosterOrder = 20;
	await idb.cache.players.put(best);

	await loadSchools([game("ncaa")]);
	assert.strictEqual((await idb.cache.players.get(pids[0]!))!.rosterOrder, 20);

	await loadSchools([game("reg")]);
	assert.isBelow((await idb.cache.players.get(pids[0]!))!.rosterOrder, 5);
});
