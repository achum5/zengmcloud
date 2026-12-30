import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { schoolTid } from "../../common/college.ts";
import { COLLEGE_BOX_STATS } from "../../common/collegeTypes.ts";
import { putCollegeLine } from "../../test/college/collegeLines.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import { player } from "../core/index.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import api from "./index.ts";

// The ratings/stats popover (the stats icon by a name) on a college player:
// his college lines, as his page shows them - not the pro lines he hasn't
// got (all 0.0, Alex 12-08).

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

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("schoolInfoCache", [0, 1].map(school) as any);
	g.setWithoutSavingToDB("collegeConfs", [
		{ cid: 0, name: "East Conference", abbrev: "E", tier: 1 },
	] as any);
	await resetCache({});
	for (const sid of [0, 1]) {
		await idb.cache.schools.put(school(sid));
	}
});

const addPlayer = async (pid: number, sid: number, year0: number) => {
	const p: any = player.generate(PLAYER.COLLEGE, 22, SEASON, false, 0, {
		firstName: "A",
		lastName: `B${pid}`,
	} as any);
	p.pid = pid;
	p.ratings.at(-1).season = SEASON;
	p.ratings.unshift({ ...p.ratings[0], season: SEASON - 1, ovr: 33 });
	p.ratings.at(-1).ovr = 41;
	for (const row of p.ratings) {
		row.fuzz = 0;
	}
	p.school = { sid, year0 };
	placeCollegePlayer(p, SEASON);
	p.awards = [];
	await idb.cache.players.put(p);
	return p;
};

const addLine = async (
	pid: number,
	sid: number,
	gp: number,
	pts: number,
	season = SEASON,
) => {
	const values: Record<string, number> = { gp };
	for (const key of COLLEGE_BOX_STATS) {
		values[key] = 0;
	}
	Object.assign(values, {
		min: 30 * gp,
		gs: gp,
		fg: 7 * gp,
		fga: 14 * gp,
		pts: pts * gp,
	});
	await putCollegeLine({ pid, sid, season, values });
};

const popover = (pid: number, extra: Record<string, unknown> = {}) =>
	api.main.ratingsStatsPopoverInfo({ pid, ...extra }) as Promise<any>;

test("a player at school: this season's college line", async () => {
	await addPlayer(1, 1, SEASON - 4);
	await addLine(1, 1, 30, 12, SEASON - 1);
	await addLine(1, 1, 22, 18);

	for (const level of [undefined, "pro", "college"] as const) {
		const out = await popover(1, { level });
		assert.strictEqual(out.type, "current");
		assert.closeTo(out.stats.pts, 18, 0.01);
		assert.strictEqual(out.stats.gp ?? 22, 22);
		assert.strictEqual(out.ratings.ovr, 41);
		assert.strictEqual(out.tid, schoolTid(1));
	}

	// A past season asked for (a past season's roster): that season's line.
	const last = await popover(1, { season: SEASON - 1 });
	assert.strictEqual(last.type, SEASON - 1);
	assert.closeTo(last.stats.pts, 12, 0.01);
	assert.strictEqual(last.ratings.ovr, 33);
});

test("a player at school with no games yet: this season, no zeros from the pros", async () => {
	await addPlayer(2, 0, SEASON);
	const out = await popover(2);
	assert.strictEqual(out.type, "current");
	assert.strictEqual(out.ratings.ovr, 41);
});

test("a declared prospect and a pro who went to college", async () => {
	const p = await addPlayer(3, 1, SEASON - 3);
	await addLine(3, 1, 30, 12, SEASON - 1);
	await addLine(3, 1, 22, 18);
	// Declared: out of school, in the draft.
	p.tid = PLAYER.UNDRAFTED;
	await idb.cache.players.put(p);
	// (His last college season, as his page's summary.)
	const prospect = await popover(3);
	assert.strictEqual(prospect.type, "current");
	assert.closeTo(prospect.stats.pts, 18, 0.01);
	assert.strictEqual(prospect.ratings.ovr, 41);
	// Next season, before the draft... his college career.
	g.setWithoutSavingToDB("season", SEASON + 1);
	p.ratings.push({ ...p.ratings.at(-1), season: SEASON + 1, ovr: 45 });
	await idb.cache.players.put(p);
	const later = await popover(3, { level: "pro" });
	assert.strictEqual(later.type, "draft");
	// (Career: 30 games of 12, 22 of 18; his last school season's ratings.)
	assert.closeTo(later.stats.pts, (30 * 12 + 22 * 18) / 52, 0.01);
	assert.strictEqual(later.ratings.ovr, 41);
	g.setWithoutSavingToDB("season", SEASON);
	p.ratings.pop();

	// Drafted: his pro lines on the pro side, his college ones on the college
	// side.
	p.tid = 0;
	p.draft.year = SEASON;
	await idb.cache.players.put(p);
	const pro = await popover(3, { level: "pro" });
	assert.strictEqual(pro.stats.pts, 0);
	// (As he was drafted, not his first college season.)
	assert.strictEqual(pro.type, "draft");
	assert.strictEqual(pro.ratings.season, SEASON);
	assert.strictEqual(pro.ratings.ovr, 41);
	assert.strictEqual(pro.age, SEASON - p.born.year);
	const college = await popover(3, { level: "college" });
	assert.closeTo(college.stats.pts, 18, 0.01);
});

test("no college level: as BBGM", async () => {
	g.setWithoutSavingToDB("collegeLevel", false);
	await addPlayer(4, 1, SEASON - 4);
	await addLine(4, 1, 22, 18);
	const p = (await idb.cache.players.get(4))!;
	p.tid = 0;
	await idb.cache.players.put(p);
	const out = await popover(4, { level: "college" });
	assert.strictEqual(out.stats.pts, 0);
});
