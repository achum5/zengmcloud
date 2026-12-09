import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import type { Player } from "../../../common/types.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { collegePreseason } from "./season.ts";
import { classSizeFor } from "./setup.ts";
import { collegeStarsNeedFix, fixCollegeStars } from "./starsRepair.ts";

// Fix Recruit Stars (League Settings) in a league whose schools arrived
// before 2026-12-09, when every class the schools started with got far too
// many five-stars (Alex's serious league: ~58 a class, every real prospect
// one). Pressed once, the players the schools started with get the stars
// the arrival rule gives - at school, gone pro or retired - and nothing else
// about anyone changes; signees recruited since keep theirs.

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
const realRandom = Math.random;

beforeAll(async () => {
	for (const name of [...IDB_GLOBALS, "indexedDB"]) {
		previousGlobals.set(name, (globalThis as any)[name]);
	}
	for (const name of IDB_GLOBALS) {
		(globalThis as any)[name] = fakeIndexedDB[name];
	}
	globalThis.indexedDB = new fakeIndexedDB.IDBFactory();
	Math.random = makeSeededRandom(7);
	resetG();
	g.setWithoutSavingToDB("season", 2026);
	// (No Global Settings School Info.)
	idb.meta = {
		get: async () => undefined,
		put: async () => {},
	} as any;
	idb.league = await connectLeague(1);
	// (Flushed for real: a retiree is only in the database.)
	await resetCache({}, { stubFlush: false });
	idb.cache._db = idb.league;
});

afterAll(() => {
	Math.random = realRandom;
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

const fiveStarsByClass = (players: Player[]) => {
	const counts = new Map<number, number>();
	for (const p of players) {
		if (p.school && !p.school.recruited && p.school.stars === 5) {
			counts.set(p.school.year0, (counts.get(p.school.year0) ?? 0) + 1);
		}
	}
	return counts;
};

const withoutStars = (p: Player) =>
	JSON.stringify({ ...p, school: { ...p.school, stars: undefined } });

test(
	"Fix Recruit Stars gives an old league's starting classes the arrival rule's stars, once",
	{ timeout: 300_000 },
	async () => {
		g.setWithoutSavingToDB("collegeLevel", false);
		g.setWithoutSavingToDB("collegeLevelPending", true);
		await collegePreseason();
		assert.strictEqual(g.get("collegeDraftFrom"), 2026);
		// A league whose schools arrive now has its stars by the rule already.
		assert.isTrue(g.get("collegeArrivalStars"));
		assert.isFalse(await collegeStarsNeedFix());
		assert.strictEqual(await fixCollegeStars(), 0);

		const players = await idb.cache.players.getAllWithSchools();
		const arrived = players.filter(
			(p) => p.school && !p.school.recruited && p.school.year0 <= 2026,
		);
		const ruleStars = new Map(arrived.map((p) => [p.pid, p.school!.stars]));

		// As a league whose schools arrived before 2026-12-09 had them: the
		// best 58 of every class five-stars.
		g.setWithoutSavingToDB("collegeArrivalStars", undefined);
		for (const year0 of new Set(arrived.map((p) => p.school!.year0))) {
			const inClass = arrived
				.filter((p) => p.school!.year0 === year0)
				.sort((a, b) => b.value - a.value);
			for (const [i, p] of inClass.entries()) {
				if (p.school!.stars !== undefined) {
					p.school!.stars = i < 58 ? 5 : Math.min(p.school!.stars, 4);
					await idb.cache.players.put(p);
				}
			}
		}
		for (const count of fiveStarsByClass(arrived).values()) {
			assert.strictEqual(count, 58);
		}

		// The best of the oldest class long retired (only in the database),
		// with a star.
		const retiree = arrived
			.filter((p) => p.school!.year0 === 2022)
			.sort((a, b) => b.value - a.value)[0]!;
		retiree.school!.stars = 1;
		retiree.tid = PLAYER.RETIRED;
		retiree.retiredYear = 2025;
		await idb.cache.players.delete(retiree.pid);
		await idb.cache.flush();
		await idb.league.put("players", structuredClone(retiree));

		const before = new Map(
			[...(await idb.cache.players.getAllWithSchools()), retiree].map((p) => [
				p.pid,
				withoutStars(p),
			]),
		);

		assert.isTrue(await collegeStarsNeedFix());
		const fixed = await fixCollegeStars();
		assert.isAbove(fixed, 0);
		assert.isTrue(g.get("collegeArrivalStars"));
		assert.isFalse(await collegeStarsNeedFix());

		const after = await idb.cache.players.getAllWithSchools();
		const afterArrived = after.filter(
			(p) => p.school && !p.school.recruited && p.school.year0 <= 2026,
		);
		// The retiree's fixed too.
		assert.isAtLeast(
			afterArrived.find((p) => p.pid === retiree.pid)?.school!.stars ?? 0,
			4,
		);

		// No more than a high school class's 30 five-stars in any class (here
		// nobody had gone pro before the schools arrived, so each keeps its
		// 30; in a league with pros, they take places in their classes).
		const classSize = classSizeFor((await idb.cache.schools.getAll()).length);
		const counts = fiveStarsByClass(afterArrived);
		for (const year0 of [2022, 2023, 2024, 2025, 2026]) {
			assert.isAtMost(
				counts.get(year0) ?? 0,
				Math.round((30 * classSize) / 1460),
			);
		}
		// Each class as the schools' arrival gave it (the ranking has the
		// services' error, as recruiting's does, so not always the same
		// players).
		const histogram = (stars: (number | undefined)[]) =>
			JSON.stringify(
				[1, 2, 3, 4, 5].map((n) => stars.filter((x) => x === n).length),
			);
		for (const year0 of [2022, 2023, 2024, 2025, 2026]) {
			const inClass = afterArrived.filter((p) => p.school!.year0 === year0);
			assert.strictEqual(
				histogram(inClass.map((p) => p.school!.stars)),
				histogram(inClass.map((p) => ruleStars.get(p.pid))),
			);
		}

		// Nothing but stars changed, for anyone.
		for (const p of after) {
			assert.strictEqual(withoutStars(p), before.get(p.pid));
		}

		// Pressed once: it's gone.
		assert.strictEqual(await fixCollegeStars(), 0);
	},
);
