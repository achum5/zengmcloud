import { placeCollegePlayer } from "./players.ts";
import { putTestSchools } from "../../../test/college/schoolSeasons.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, test } from "vitest";
import { schoolTid } from "../../../common/college.ts";
import type { CollegeScheduleGame } from "../../../common/collegeTypes.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { STORES } from "../../db/Cache.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { playCollegeGameNight } from "./season.ts";

// One college game watched (or simmed) is one game, as a pro game is
// (game.play with its gid): the rest of its night stays on the schedule, to
// be played with the pro day (Alex 2026-12-08: the whole night was played,
// so the Daily Schedule's "today" moved on a day).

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

test("one college game played on its own leaves the rest of its night to play", async () => {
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
	for (const sid of [0, 1, 2, 3]) {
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
	await putTestSchools([0, 1, 2, 3]);
	const gid = (n: number) => season * 100000 + n;
	for (const [n, day, home, away] of [
		[1, 2, 0, 1],
		[2, 2, 2, 3],
		[3, 3, 0, 2],
	] as const) {
		await idb.cache.schedule.put({
			gid: gid(n),
			day,
			homeTid: schoolTid(home),
			awayTid: schoolTid(away),
			kind: "reg",
		} as CollegeScheduleGame);
	}
	// The pros' day 1, still to play.
	await idb.cache.schedule.put({ gid: 1, day: 1, homeTid: 0, awayTid: 1 });
	await idb.cache.schedule.put({ gid: 2, day: 2, homeTid: 1, awayTid: 0 });

	const played = await playCollegeGameNight(gid(1), true);
	assert.isAbove(played!.playByPlay!.length, 100);
	assert.isDefined(await idb.cache.games.get(gid(1)));
	assert.isUndefined(await idb.cache.games.get(gid(2)));
	assert.deepStrictEqual(
		(await idb.cache.collegeSchedule()).map((game) => game.gid).sort(),
		[gid(2), gid(3)],
	);

	// Its night's other game, simmed on its own.
	assert.isDefined(await playCollegeGameNight(gid(2), false));
	assert.isDefined(await idb.cache.games.get(gid(2)));

	// Tomorrow's game isn't tonight's: not played.
	assert.isUndefined(await playCollegeGameNight(gid(3), false));
	assert.isUndefined(await idb.cache.games.get(gid(3)));
});
