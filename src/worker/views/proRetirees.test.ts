import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { schoolTid } from "../../common/college.ts";
import type { Player, PlayerStats } from "../../common/types.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { player } from "../core/index.ts";
import { newStatsRow } from "../core/player/newStatsRow.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { loadRows } from "../util/milestoneWatch.ts";
import frivolitiesDraftClasses from "./frivolitiesDraftClasses.ts";
import history from "./history.ts";
import most from "./most.ts";

// A pro league with the college level: the players whose careers ended at
// school (graduated, or quit) are retired, but they never played pro, so the
// pro league's lists of retirees (Season Summary, Most, Milestone Watch,
// Draft Classes) leave them out, and a pro's college seasons aren't his pro
// career.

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

const statsRow = (season: number, tid: number, pts: number, ws: number) => {
	const row = newStatsRow(season, tid, false) as PlayerStats;
	Object.assign(row, {
		gp: 30,
		min: 900,
		pts,
		ows: ws / 2,
		dws: ws / 2,
	});
	return row;
};

// A player with these seasons: [season, tid, points, win shares].
const makePlayer = (
	pid: number,
	tid: number,
	draftYear: number,
	seasons: [number, number, number, number][],
	school?: {
		sid: number;
		year0: number;
		exit?: "draft" | "graduated" | "quit";
	},
) => {
	const p = player.generate(tid, 22, draftYear, false, 0, {
		firstName: "A",
		lastName: `B${pid}`,
	} as any) as Player;
	p.pid = pid;
	p.tid = tid;
	p.awards = [];
	p.stats = seasons.map(([season, tid2, pts, ws]) =>
		statsRow(season, tid2, pts, ws),
	);
	p.statsTids = [...new Set(p.stats.map((row) => row.tid))];
	if (school) {
		p.school = school;
	}
	if (tid === PLAYER.RETIRED) {
		p.retiredYear = SEASON;
	}
	return p;
};

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", SEASON + 1);
	g.setWithoutSavingToDB("phase", PHASE.PRESEASON);
	g.setWithoutSavingToDB("startingSeason", SEASON - 10);
	g.setWithoutSavingToDB("collegeLevel", true);
	await resetCache({});

	const retirees = [
		// A pro's whole pro career.
		makePlayer(1, PLAYER.RETIRED, SEASON - 10, [
			[SEASON - 2, 0, 1500, 10],
			[SEASON - 1, 0, 1500, 10],
			[SEASON, 0, 1500, 10],
		]),
		// A pro who came out of college: his college seasons first.
		makePlayer(
			4,
			PLAYER.RETIRED,
			SEASON - 5,
			[
				[SEASON - 6, schoolTid(0), 900, 6],
				[SEASON - 5, schoolTid(0), 900, 6],
				[SEASON - 4, 1, 1000, 8],
				[SEASON, 1, 1000, 8],
			],
			{ sid: 0, year0: SEASON - 6, exit: "draft" },
		),
		// Careers that ended at school (collegeLevel/portal.ts leaveCollege):
		// retired, his draft year his last college season.
		makePlayer(
			2,
			PLAYER.RETIRED,
			SEASON,
			[
				[SEASON - 3, schoolTid(1), 800, 9],
				[SEASON - 2, schoolTid(1), 800, 9],
				[SEASON - 1, schoolTid(1), 800, 9],
				[SEASON, schoolTid(1), 800, 9],
			],
			{ sid: 1, year0: SEASON - 3, exit: "graduated" },
		),
		makePlayer(3, PLAYER.RETIRED, SEASON, [[SEASON, schoolTid(2), 700, 30]], {
			sid: 2,
			year0: SEASON,
			exit: "quit",
		}),
	];
	for (const p of retirees) {
		await idb.league.put("players", p);
	}

	// Active: a pro out of college, and one still at school.
	await idb.cache.players.put(
		makePlayer(
			5,
			2,
			SEASON - 2,
			[
				[SEASON - 2, schoolTid(0), 600, 5],
				[SEASON - 1, 2, 400, 3],
				[SEASON, 2, 400, 3],
			],
			{ sid: 0, year0: SEASON - 2, exit: "draft" },
		),
	);
	await idb.cache.players.put(
		makePlayer(6, schoolTid(0), SEASON + 2, [[SEASON, schoolTid(0), 500, 4]], {
			sid: 0,
			year0: SEASON - 1,
		}),
	);

	await idb.cache.awards.put({
		season: SEASON,
		bestRecordConfs: [],
		awards: [],
	} as any);
});

const loadView = async (view: any, params: Record<string, unknown>) =>
	await view.load({
		inputs: view.processInputs ? view.processInputs(params) : params,
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});

const pidsOf = (rows: { pid: number }[]) =>
	rows.map((p) => p.pid).sort((a, b) => a - b);

test("the pro league's retirees: pros only", async () => {
	assert.deepStrictEqual(
		pidsOf(await idb.merged.players.getAll({ retiredYear: SEASON })),
		[1, 4],
	);
	assert.deepStrictEqual(
		pidsOf(await idb.merged.players.getAll({ activeAndRetired: true })),
		[1, 4, 5],
	);
});

test("Season Summary: Retired Players are the pros who retired", async () => {
	const out: any = await loadView(history, { season: SEASON });
	assert.strictEqual(out.college, false);
	assert.strictEqual(out.invalidSeason, false);
	assert.deepStrictEqual(pidsOf(out.retiredPlayers), [1, 4]);
	// His pro win shares, not his college ones.
	const p4 = out.retiredPlayers.find((p: any) => p.pid === 4);
	assert.strictEqual(p4.stat, 16);
	assert.strictEqual(p4.t.tid, 1);
});

test("Most (Hall of Good, best rookie seasons): pro careers only", async () => {
	const good: any = await loadView(most, { type: "hall_of_good" });
	assert.deepStrictEqual(pidsOf(good.players), [1, 4]);
	// Ranked on his pro seasons: 16 win shares to the pro's 30.
	assert.deepStrictEqual(
		good.players.map((p: any) => p.pid),
		[1, 4],
	);

	// A pro out of college: his first pro season is his rookie season.
	const rookies: any = await loadView(most, { type: "rookies" });
	assert.ok(rookies.players.some((p: any) => p.pid === 4));
	assert.ok(!rookies.players.some((p: any) => p.pid === 2 || p.pid === 3));
});

test("Milestone Watch rows: pro careers only", async () => {
	const rows = await loadRows();
	assert.deepStrictEqual(pidsOf(rows), [1, 4, 5]);
	const byPid = new Map(rows.map((row) => [row.pid, row]));
	assert.strictEqual(byPid.get(4)!.career.pts, 2000);
	assert.strictEqual(byPid.get(4)!.from, SEASON - 4);
	assert.strictEqual(byPid.get(5)!.career.pts, 800);
	assert.strictEqual(byPid.get(5)!.active, true);
});

test("Draft Classes: the pro league's players, valued on pro seasons", async () => {
	const out: any = await loadView(frivolitiesDraftClasses, {});
	const seasons = out.draftClasses.map((row: any) => row.season);
	// College careers that ended in SEASON make no draft class of SEASON.
	assert.ok(!seasons.includes(SEASON));
	const class4 = out.draftClasses.find((row: any) => row.season === SEASON - 5);
	assert.strictEqual(class4.bestPlayer.pid, 4);
	assert.strictEqual(class4.value, 16);
});
