import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, test } from "vitest";
import { schoolTid } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import {
	freshSchoolSeason,
	putSchoolSeason,
	putTestSchools,
} from "../../test/college/schoolSeasons.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import { simCollegeGames } from "../core/collegeLevel/sim.ts";
import {
	collegeEfficiency,
	collegeLineOf,
	predictCollegeGame,
	savePreseasonEfficiency,
} from "../core/collegeLevel/efficiency.ts";
import { putCollegeLine } from "./liveGameInfo.ts";

// A college game's line on the live game's header and the box score's banner
// (putCollegeLine): the one its schedule and scores bar quoted going in -
// the efficiency ratings' through the night before - spread and total, in
// place of the pro total's math. None for a game of a season gone by.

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

test("a played college game keeps the line quoted before its night", async () => {
	resetG();
	const season = g.get("season");
	const players = [];
	let pid = 0;
	for (const sid of [0, 1, 2, 3]) {
		for (let i = 0; i < 13; i++) {
			const p: any = player.generate(PLAYER.COLLEGE, 19, season + 2, false, 0, {
				firstName: "A",
				lastName: `B${pid}`,
			} as any);
			// (One school far better than the rest: a line well off even.)
			await player.develop(p, sid === 0 ? 8 : 0);
			p.pid = pid;
			pid += 1;
			p.school = { sid, year0: season };
			placeCollegePlayer(p, season);
			players.push(p);
		}
	}
	await resetCache({ players });
	for (const sid of [0, 1, 2, 3]) {
		await putSchoolSeason(freshSchoolSeason(season, sid, 0, 50));
	}
	await putTestSchools([0, 1, 2, 3]);
	// (Each school's preseason rating, as the season's start saves it.)
	await savePreseasonEfficiency();

	const night = (day: number, gid: number) => [
		{
			gid,
			day,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "reg" as const,
		},
		{
			gid: gid + 1,
			day,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "reg" as const,
		},
	];
	// Night 1 played; night 2's line quoted (the schedule's), then played.
	await simCollegeGames(night(1, 1));
	const p = predictCollegeGame(
		await collegeEfficiency(season),
		schoolTid(0),
		schoolTid(1),
		false,
	);
	assert.isDefined(p);
	const quoted = collegeLineOf(p!);
	await simCollegeGames(night(2, 3), 3);

	const game = (await idb.cache.games.get(3))!;
	const box: { spread?: number; gamecast?: { total?: number } } = {
		gamecast: { total: 219.5 },
	};
	await putCollegeLine(box, game);
	assert.strictEqual(box.spread, quoted.spread);
	assert.strictEqual(box.gamecast!.total, quoted.total);
	assert.isAbove(box.spread!, 0);
	assert.isBelow(box.gamecast!.total!, 180);

	// A season gone by: no line, rather than the pro math's total.
	const old = { spread: 3, gamecast: { total: 219.5 } };
	await putCollegeLine(old, { ...game, season: season - 1 });
	assert.isUndefined(old.spread);
	assert.isUndefined(old.gamecast.total);
});
