import type { CollegeScheduleGame } from "../../common/collegeTypes.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
	putLegacySchoolSeasonInDb,
} from "../../test/college/schoolSeasons.ts";
import {
	type LegacyCollegeGame,
	proGameOfLegacy,
} from "../../common/collegeBox.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { schoolTid, sidOfTid } from "../../common/college.ts";
import { type LegacySchoolSeason } from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g, local } from "../util/index.ts";
import { makeSchools } from "../core/collegeLevel/setup.ts";
import { tickerItemsFor } from "../util/updateTickerItems.ts";
import { PHASE } from "../../common/constants.ts";
import { boxScore } from "./gameLog.ts";
import notes from "./notes.ts";
import api from "../api/index.ts";

// The pro setNote, which a school's season and a college game go through.
const setCollegeNote = (info: any, editedNote: string) =>
	api.main.setNote({ ...info, editedNote });

// BBGM's own note reads, on the college side's selectors.
const getCollegeGamesWithNotes = async () =>
	(await idb.merged.games.getAll({ collegeNote: true })).sort(
		(a, b) => a.gid - b.gid,
	);
const getSchoolSeasonsWithNotes = async () =>
	(await idb.merged.teamSeasons.getAll({ note: true, college: true })).sort(
		(a, b) => a.season - b.season || a.tid - b.tid,
	);

// The Notes page's Clear all on the college side (BBGM's clearNotes), and
// its undo.
const clearCollegeNotes = async (type: "game" | "teamSeason") => {
	const key = await api.main.clearNotes({ type, college: true });
	return () => local.undoLog.undo(key!);
};

// College stage 32: the college ticker on the college side of a pro league
// running its college level, and notes on a school's season and on a college
// game, as BBGM keeps them on a pro team's season and a pro game.

const SEASON = 2026;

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

const { confs, schools } = makeSchools();

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	await resetCache({});
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("collegeConfs", confs);
	g.setWithoutSavingToDB(
		"schoolInfoCache",
		schools.map((s) => ({
			abbrev: s.abbrev,
			region: s.region,
			name: s.name,
			cid: s.cid,
		})),
	);
	for (const s of schools.slice(0, 12)) {
		await idb.cache.schools.put(s);
		await putLegacySchoolSeason(schoolSeason(s.sid, s.cid));
	}
});

const schoolSeason = (sid: number, cid: number): LegacySchoolSeason => ({
	rid: legacyRid(SEASON, sid),
	sid,
	season: SEASON,
	cid,
	gp: 0,
	won: sid,
	lost: 1,
	wonConf: sid % 3,
	lostConf: 1,
	wonHome: 0,
	lostHome: 0,
	wonAway: 0,
	lostAway: 0,
	pts: 0,
	oppPts: 0,
	streak: 0,
	prestige: 50,
	tourneyRoundsWon: -1,
	confTourneyRoundsWon: 0,
});

const makeGameLegacy = (
	gid: number,
	day: number,
	homeSid: number,
	awaySid: number,
	homePts: number,
	awayPts: number,
): LegacyCollegeGame => {
	const home = {
		sid: homeSid,
		pts: homePts,
		ptsQtrs: [],
		stats: [],
		players: [],
		won: 5,
		lost: 2,
	};
	const away = { sid: awaySid, pts: awayPts, ptsQtrs: [], stats: [] };
	const homeWon = homePts > awayPts;
	return {
		gid,
		season: SEASON,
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
const makeGame = (...args: Parameters<typeof makeGameLegacy>) =>
	proGameOfLegacy(makeGameLegacy(...args));

// College gids are season * 100000 + n.
const GID = SEASON * 100000;

// The college side's ticker is the pros' (updateTickerItems.ts), on the
// college level's games, slate and news.
const collegeTicker = async () => {
	const items = await tickerItemsFor(true, { fresh: true });
	return {
		played: items.flatMap((item) => (item.type === "score" ? [item.gid] : [])),
		first: items.find((item) => item.type === "score"),
		upcoming: items.flatMap((item) => (item.type === "upcoming" ? [item] : [])),
	};
};

test("a league running its college level has a college ticker for its college side", async () => {
	// A pro league whose user coaches school 6.
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	g.setWithoutSavingToDB("userSid", 6);
	await idb.league.put("games", makeGame(GID + 1, 12, 2, 3, 80, 61));
	await idb.cache.games.put(makeGame(GID + 2, 12, 6, 4, 55, 71));
	await idb.cache.schedule.put({
		gid: GID + 10,
		day: 15,
		homeTid: schoolTid(8),
		awayTid: schoolTid(9),
		kind: "reg",
	} as CollegeScheduleGame);
	const side = await collegeTicker();
	// The coach's school's game first.
	assert.deepStrictEqual(side.played, [GID + 2, GID + 1]);
	assert.strictEqual(
		side.first?.type === "score" && side.first.home.tid,
		schoolTid(6),
	);
	assert.deepStrictEqual(
		side.upcoming.map((item) => item.key),
		[`up-${GID + 10}`],
	);
	assert.isTrue(
		side.upcoming[0]?.type === "upcoming" && side.upcoming[0].college,
	);

	// One who coaches no school: the same nights, ranked schools first.
	g.setWithoutSavingToDB("userSid", undefined);
	assert.deepStrictEqual((await collegeTicker()).played, [GID + 1, GID + 2]);

	// The pros' ticker leaves the college level's games out.
	assert.isFalse(
		(await tickerItemsFor(false, { fresh: true })).some(
			(item) => item.type === "score",
		),
	);
});

test("notes on a college game: its box score, the Notes page, Clear all and its undo", async () => {
	// One in the database only, one in the cache.
	await idb.league.put("games", makeGame(GID + 1, 10, 0, 1, 70, 60));
	await idb.cache.games.put(makeGame(GID + 2, 12, 2, 3, 61, 80));
	await idb.cache.games.put(makeGame(GID + 3, 12, 4, 5, 61, 80));
	await setCollegeNote({ type: "game", gid: GID + 1 }, "Upset of the year");
	await setCollegeNote({ type: "game", gid: GID + 2 }, "Senior night");

	assert.strictEqual(
		((await boxScore(GID + 1)) as any).note,
		"Upset of the year",
	);
	assert.deepStrictEqual(
		(await getCollegeGamesWithNotes()).map((game) => game.gid),
		[GID + 1, GID + 2],
	);

	// The college side's Notes page lists them (S0 beat S1 at home), the pro
	// side's doesn't.
	const page: any = await notes.load({
		inputs: { type: "game", college: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
	} as any);
	assert.deepStrictEqual(
		page.games.map((game: any) => [game.gid, game.home.abbrev, game.winner]),
		[
			[GID + 1, schools[0]!.abbrev, 0],
			[GID + 2, schools[2]!.abbrev, 1],
		],
	);
	assert.strictEqual(page.games[0].home.tid, schoolTid(0));
	const proPage: any = await notes.load({
		inputs: { type: "game", college: false },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
	} as any);
	assert.lengthOf(proPage.games, 0);

	// An empty note takes it off.
	await setCollegeNote({ type: "game", gid: GID + 2 }, "");
	assert.deepStrictEqual(
		(await getCollegeGamesWithNotes()).map((game) => game.gid),
		[GID + 1],
	);

	// Clear all, and undo.
	const undo = await clearCollegeNotes("game");
	assert.lengthOf(await getCollegeGamesWithNotes(), 0);
	await undo();
	assert.strictEqual(
		(await getCollegeGamesWithNotes())[0]!.note,
		"Upset of the year",
	);
});

test("notes on a school's season: the college side's Notes page lists them", async () => {
	// Last season's, in the database only.
	const old = {
		...schoolSeason(4, (await idb.cache.schools.get(4))!.cid),
		rid: legacyRid(SEASON - 1, 4),
		season: SEASON - 1,
		tourneyRoundsWon: 6,
	};
	await putLegacySchoolSeasonInDb(old);
	await setCollegeNote(
		{ type: "teamSeason", tid: schoolTid(4), season: SEASON - 1 },
		"Title team",
	);
	await setCollegeNote(
		{ type: "teamSeason", tid: schoolTid(2), season: SEASON },
		"Rebuild",
	);
	let threw = false;
	try {
		await setCollegeNote(
			{ type: "teamSeason", tid: schoolTid(2), season: SEASON - 5 },
			"No such season",
		);
	} catch {
		threw = true;
	}
	assert.isTrue(threw);

	assert.deepStrictEqual(
		(await getSchoolSeasonsWithNotes()).map((ss) => [
			sidOfTid(ss.tid),
			ss.season,
		]),
		[
			[4, SEASON - 1],
			[2, SEASON],
		],
	);

	const page: any = await notes.load({
		inputs: { type: "teamSeason", college: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
	} as any);
	const rows = page.teams.map((t: any) => [
		t.tid,
		t.season,
		t.note,
		t.roundsWonText,
	]);
	assert.deepStrictEqual(rows, [
		[schoolTid(4), SEASON - 1, "Title team", "National champions"],
		[schoolTid(2), SEASON, "Rebuild", ""],
	]);

	const undo = await clearCollegeNotes("teamSeason");
	assert.lengthOf(await getSchoolSeasonsWithNotes(), 0);
	await undo();
	assert.lengthOf(await getSchoolSeasonsWithNotes(), 2);
});
