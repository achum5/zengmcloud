import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { SCHOOL_TID_OFFSET } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { player } from "../core/index.ts";
import { env } from "../util/env.ts";
import { foldAway } from "./foldAway.ts";
import { isFolded } from "./foldedRows.ts";
import { idb } from "./index.ts";

const make = (tid: number) => {
	const p: any = player.generate(tid, 19, 2016, true, DEFAULT_LEVEL);
	p.stats = [{ season: 2016, tid, pts: 100, ptsMax: [30, 4] }];
	return p;
};

const SCHOOL = SCHOOL_TID_OFFSET + 12;

beforeAll(() => {
	env.mobile = true;
	resetG();
});
afterAll(() => {
	env.mobile = false;
});

let rows: any[];
beforeEach(async () => {
	await resetCache({
		players: [make(0), make(SCHOOL), make(PLAYER.COLLEGE)],
	});
	rows = Object.values(idb.cache._data.players);
	idb.cache._dirtyRecords.players.clear();
});

test("a phone's college players are folded up, its pros are not", async () => {
	const before = structuredClone(rows);
	await foldAway(idb.cache);
	assert.deepStrictEqual(rows.map(isFolded), [false, true, true]);
	assert.strictEqual(rows[1].tid, SCHOOL);
	assert(isFolded(rows[1]));

	const [school] = await idb.cache.players.indexGetAll("playersByTid", SCHOOL);
	assert.strictEqual(school, rows[1]);
	assert.deepStrictEqual(structuredClone(rows), before);
});

test("nothing is folded on a computer", async () => {
	await foldAway(idb.cache, false);
	assert(!rows.some(isFolded));
});

test("one handed out, or not saved yet, is left alone", async () => {
	const p = (await idb.cache.players.get(rows[1].pid))!;
	await idb.cache.players.put(rows[2]);
	await foldAway(idb.cache);
	assert(!rows.some(isFolded));
	assert.strictEqual(p, rows[1]);
});

test("a change to one that was folded is kept", async () => {
	await foldAway(idb.cache);
	const p: any = (await idb.cache.players.get(rows[1].pid))!;
	p.stats[0].pts += 5;
	await idb.cache.players.put(p);
	const again: any = await idb.cache.players.get(p.pid);
	assert.strictEqual(again.stats[0].pts, 105);
	assert(idb.cache._dirtyRecords.players.has(p.pid));
});
