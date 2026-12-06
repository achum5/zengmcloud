import { placeCollegePlayer } from "./players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
	schoolSeasonOf,
} from "../../../test/college/schoolSeasons.ts";
import {
	type LegacyCollegeGame,
	proGameOfLegacy,
} from "../../../common/collegeBox.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import type { LegacySchoolSeason } from "../../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { STORES } from "../../db/Cache.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { getPlayerCollegeStats, getSchoolGames } from "./read.ts";
import { finalPoll, pollTick, preseasonPoll } from "./polls.ts";
import { putCollegeLine } from "../../../test/college/collegeLines.ts";
import { makeSchools } from "./setup.ts";

// What the college pages read: a school's games and a player's stat lines,
// from the database and the cache's unflushed rows together, and the weekly
// Top 25.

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

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	await resetCache({});
});

const makeGameLegacy = (
	gid: number,
	season: number,
	day: number,
	homeSid: number,
	awaySid: number,
	homePts: number,
	awayPts: number,
): LegacyCollegeGame => {
	const home = { sid: homeSid, pts: homePts, ptsQtrs: [], stats: [] };
	const away = { sid: awaySid, pts: awayPts, ptsQtrs: [], stats: [] };
	const homeWon = homePts > awayPts;
	return {
		gid,
		season,
		day,
		kind: "reg",
		overtimes: 0,
		teams: [home, away],
		won: homeWon
			? { sid: homeSid, pts: homePts }
			: { sid: awaySid, pts: awayPts },
		lost: homeWon
			? { sid: awaySid, pts: awayPts }
			: { sid: homeSid, pts: homePts },
	};
};
// n: the game's number in its season (college gids are season * 100000 + n).
const makeGame = (
	n: number,
	...args: Parameters<typeof makeGameLegacy> extends [any, ...infer Rest]
		? Rest
		: never
) => proGameOfLegacy(makeGameLegacy(args[0] * 100000 + n, ...args));
const nOf = (game: { gid: number }) => game.gid % 100000;

test("a school's games come from disk and the cache, its season only, in order", async () => {
	// On disk: a win and a loss for school 1, another season's game, and a
	// game it isn't in.
	await idb.league.put("games", makeGame(1, SEASON, 20, 1, 2, 70, 60));
	await idb.league.put("games", makeGame(2, SEASON, 10, 3, 1, 80, 75));
	await idb.league.put("games", makeGame(3, SEASON - 1, 5, 1, 2, 70, 60));
	await idb.league.put("games", makeGame(4, SEASON, 12, 2, 3, 70, 60));
	// Not flushed yet.
	await idb.cache.games.put(makeGame(5, SEASON, 30, 4, 1, 50, 66));

	const games = await getSchoolGames(1, SEASON);
	assert.deepStrictEqual(games.map(nOf), [2, 1, 5]);
	assert.deepStrictEqual((await getSchoolGames(1, SEASON - 1)).map(nOf), [3]);
});

test("a player's college stat lines come from disk and the cache", async () => {
	for (const pid of [7, 8]) {
		const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0);
		p.pid = pid;
		p.school = { sid: 2, year0: SEASON - 1 };
		placeCollegePlayer(p, SEASON);
		await idb.cache.players.put(p);
	}
	await putCollegeLine({
		pid: 7,
		sid: 2,
		season: SEASON - 1,
		values: { gp: 1 },
	});
	await putCollegeLine({ pid: 7, sid: 2, season: SEASON, values: { gp: 1 } });
	await putCollegeLine({ pid: 8, sid: 2, season: SEASON, values: { gp: 1 } });

	const rows = await getPlayerCollegeStats(7);
	assert.deepStrictEqual(
		rows.map((row) => row.season),
		[SEASON - 1, SEASON],
	);
});

const schoolSeason = (
	sid: number,
	cid: number,
	won: number,
	lost: number,
	margin: number,
): LegacySchoolSeason => ({
	rid: legacyRid(SEASON, sid),
	sid,
	season: SEASON,
	cid,
	gp: won + lost,
	won,
	lost,
	wonConf: 0,
	lostConf: 0,
	wonHome: 0,
	lostHome: 0,
	wonAway: 0,
	lostAway: 0,
	pts: 70 * (won + lost) + margin * (won + lost),
	oppPts: 70 * (won + lost),
	streak: 0,
	prestige: 50,
	tourneyRoundsWon: -1,
	confTourneyRoundsWon: 0,
});

test("the Top 25: preseason from rosters, then weekly with results", async () => {
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	const few = schools.slice(0, 40).map((s) => ({ ...s, prestige: 50 }));
	for (const s of few) {
		await idb.cache.schools.put(s);
		await putLegacySchoolSeason(schoolSeason(s.sid, s.cid, 0, 0, 0));
	}

	// One school gets a much better roster than everyone else.
	let pid = 0;
	for (const s of few) {
		for (let i = 0; i < 8; i++) {
			const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
				firstName: "A",
				lastName: `B${pid}`,
			} as any);
			const r = p.ratings.at(-1);
			r.ovr = s.sid === few[7]!.sid ? 70 : 40;
			p.pid = pid;
			pid += 1;
			p.school = { sid: s.sid, year0: SEASON };
			placeCollegePlayer(p, SEASON);
			await idb.cache.players.put(p);
		}
	}

	await preseasonPoll();
	let polls = g.get("schoolPolls")!;
	assert.strictEqual(polls.weeks.length, 1);
	assert.strictEqual(polls.weeks[0]!.sids.length, 25);
	assert.strictEqual(polls.weeks[0]!.sids[0], few[7]!.sid);
	assert.strictEqual((await schoolSeasonOf(few[7]!.sid, SEASON))?.rank, 1);
	// A panel's ballots: 25 different schools each, 25 points down to 1.
	const week0 = polls.weeks[0]!;
	const ballots0 = g.get("schoolPollBallots")!.weeks[0]!;
	assert.isAtLeast(week0.voters!, 50);
	assert.strictEqual(ballots0.ballots.length, week0.voters);
	for (const ballot of ballots0.ballots) {
		assert.strictEqual(new Set(ballot).size, 25);
	}
	assert.strictEqual(
		week0.points!.reduce((a, b) => a + b, 0) +
			week0.others!.reduce((a, [, p]) => a + p, 0),
		week0.voters! * 325,
	);
	assert.strictEqual(
		week0.firstPlace!.reduce((a, b) => a + b, 0),
		week0.voters,
	);
	assert.strictEqual(g.get("schoolPollVoters")!.voters.length, 62);

	// Before a week of games, no new poll.
	await pollTick(15);
	assert.strictEqual(g.get("schoolPolls")!.weeks.length, 1);

	// Weeks of results: one unbeaten school, the stacked one losing a lot.
	for (const s of few) {
		const ss = schoolSeason(s.sid, s.cid, 6, 6, 0);
		if (s.sid === few[20]!.sid) {
			Object.assign(ss, schoolSeason(s.sid, s.cid, 12, 0, 20));
		} else if (s.sid === few[7]!.sid) {
			Object.assign(ss, schoolSeason(s.sid, s.cid, 2, 10, -15));
		}
		await putLegacySchoolSeason(ss);
	}
	await pollTick(50);
	polls = g.get("schoolPolls")!;
	assert.strictEqual(polls.weeks.length, 2);
	// Weeks counted from the opener: the poll is dated to the last full week.
	assert.strictEqual((polls.weeks[1]!.day - 13) % 7, 0);
	assert.isAtMost(polls.weeks[1]!.day, 50);
	assert.isBelow(polls.weeks[1]!.sids.indexOf(few[20]!.sid), 3);
	assert.isAbove(polls.weeks[1]!.sids.indexOf(few[20]!.sid), -1);

	await finalPoll(139);
	await finalPoll(139);
	polls = g.get("schoolPolls")!;
	assert.strictEqual(polls.weeks.length, 3);
	assert.isTrue(polls.weeks[2]!.final);
	await pollTick(160);
	assert.strictEqual(g.get("schoolPolls")!.weeks.length, 3);
});
