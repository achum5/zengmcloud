import { placeCollegePlayer } from "./players.ts";
import { putTestSchools } from "../../../test/college/schoolSeasons.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, test } from "vitest";
import { schoolTid } from "../../../common/college.ts";
import type {
	CollegeGame,
	CollegeScheduleGame,
} from "../../../common/collegeTypes.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { STORES } from "../../db/Cache.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { playCollegeDay } from "./season.ts";

// THE COLLEGE LEAGUE'S DAY ON BBGM'S DAY LOOP (game/play.ts countDownDay):
// once a pro day's games are played, the college nights that go with it are
// played, each as a day of its own, before the day is counted down. A night
// further ahead waits for its own pro day, and a game already played (its
// result in, its schedule row not deleted - a league mate's device) is
// swept off the schedule first, as BBGM sweeps a day's, never played twice.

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
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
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

test("a pro day plays its college nights, sweeping games already played", async () => {
	resetG();
	const season = 2016;
	g.setWithoutSavingToDB("season", season);
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	// College nights 1 and 2 go with the pros' day 1, night 3 with day 2.
	g.setWithoutSavingToDB("collegeDayMaps", {
		[season]: { dated: false, days: [1, 1, 2] },
	});
	const players = [];
	let pid = 0;
	for (const sid of [0, 1, 2, 3, 4, 5]) {
		for (let i = 0; i < 13; i++) {
			const p: any = player.generate(PLAYER.COLLEGE, 19, season + 2, false, 0, {
				firstName: "A",
				lastName: `B${pid}`,
			} as any);
			await player.develop(p, 0);
			p.pid = pid;
			pid += 1;
			p.school = { sid, year0: season };
			placeCollegePlayer(p, season);
			players.push(p);
		}
	}
	await resetCache({ players });
	await putTestSchools([0, 1, 2, 3, 4, 5]);
	const gid = (n: number) => season * 100000 + n;
	for (const [n, day, home, away] of [
		[1, 1, 0, 1],
		[2, 2, 2, 3],
		// Played on a league mate's device: its result is here (below), its
		// row's deletion isn't.
		[3, 2, 4, 5],
		[4, 3, 0, 2],
	] as const) {
		await idb.cache.schedule.put({
			gid: gid(n),
			day,
			homeTid: schoolTid(home),
			awayTid: schoolTid(away),
			kind: "reg",
		} as CollegeScheduleGame);
	}
	const elsewhere = {
		gid: gid(3),
		season,
		day: 2,
		kind: "reg",
		teams: [{ tid: schoolTid(4) }, { tid: schoolTid(5) }],
	} as unknown as CollegeGame;
	await idb.league.put("games", elsewhere as any);
	// The pros' day 1 is played (off the schedule): day 2 is next.
	await idb.cache.schedule.put({ gid: 2, day: 2, homeTid: 1, awayTid: 0 });

	await playCollegeDay();

	// Day 1's nights: played, the league mate's game swept, not replayed.
	assert.isDefined(await idb.cache.games.get(gid(1)));
	assert.isDefined(await idb.cache.games.get(gid(2)));
	assert.isUndefined(await idb.cache.games.get(gid(3)));
	assert.deepStrictEqual(
		((await idb.league.get("games", gid(3))) as any).teams,
		elsewhere.teams,
	);
	// Day 2's night waits for its pro day.
	assert.deepStrictEqual(
		(await idb.cache.collegeSchedule()).map((game) => game.gid),
		[gid(4)],
	);
	assert.isUndefined(await idb.cache.games.get(gid(4)));

	// Nothing for a pro playoff day.
	g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
	await idb.cache.schedule.delete(2);
	await playCollegeDay();
	assert.isUndefined(await idb.cache.games.get(gid(4)));
});
