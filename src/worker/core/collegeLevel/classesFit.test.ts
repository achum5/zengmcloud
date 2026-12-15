import { assert, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { COLLEGE_SEASONS } from "../../../common/college.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import type { Player, PlayerWithoutKey } from "../../../common/types.ts";
import { last } from "../../../common/utils.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { player } from "../index.ts";
import { collegeClassesNeedFit, fitCollegeClasses } from "./classesFit.ts";
import { draftYearsByRank, leaversByYear } from "./draftClass.ts";
import { collegeLevelPlayers } from "./players.ts";
import {
	calibrateClass,
	genFreshman,
	genRosters,
	makeSchools,
	realFilledDraftYears,
} from "./setup.ts";

// Made-up college prospects next to a real players league's real draft
// classes (Alex, 2026-12-15: his league's 2027 class was twice as deep as
// BBGM's): made-up players are pros only where real classes don't fill the
// draft, as BBGM's own mostly real draft classes are filled with scrubs. A
// league with no real classes makes its classes exactly as before, and Fix
// College Classes does the same to the classes an older league made.

const SEASON = 2026;

const realRandom = Math.random;
beforeEach(async () => {
	Math.random = makeSeededRandom(5);
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON);
	// (No relatives: no database to find them in - relatives.ts.)
	g.setWithoutSavingToDB("sonRate", 0);
	g.setWithoutSavingToDB("brotherRate", 0);
	await resetCache({});
	return () => {
		Math.random = realRandom;
	};
});

// A real draft class of `n` prospects still to be drafted in `year`.
const addRealClass = async (year: number, n: number) => {
	for (let i = 0; i < n; i++) {
		const p = player.generate(PLAYER.UNDRAFTED, 19, year, false, 0) as Player;
		p.real = true;
		await player.updateValues(p);
		await idb.cache.players.add(p);
	}
};

const freshmen = async (n: number, year0 = SEASON) => {
	const players: PlayerWithoutKey[] = [];
	for (let i = 0; i < n; i++) {
		players.push(await genFreshman(year0, 0));
	}
	return players;
};

// Pros keep their ratings, non-pros come out far lower: the made-up
// players who kept their ovr.
const keptOvr = (before: number[], players: PlayerWithoutKey[]) =>
	players.filter((p, i) => last(p.ratings).ovr >= before[i]!).length;

test("draft years by rank: each class year's leavers, then the seniors", () => {
	const perYear = leaversByYear(56);
	const years = draftYearsByRank(2026, 2026, 56, perYear);
	assert.strictEqual(years.length, 56);
	assert.deepEqual(
		[2026, 2027, 2028, 2029, 2030].map(
			(y) => years.filter((x) => x === y).length,
		),
		[15, 7, 4, 3, 27],
	);
	// A season in: its freshman leavers are gone.
	const later = draftYearsByRank(2026, 2027, 41, perYear);
	assert.strictEqual(later[0], 2027);
	assert.strictEqual(later.filter((y) => y === 2027).length, 7);
});

test("real classes fill their draft years: the years with more real prospects than half a class", async () => {
	await addRealClass(SEASON + 1, 40);
	await addRealClass(SEASON + 2, 20);
	assert.deepEqual([...(await realFilledDraftYears())], [SEASON + 1]);
});

test("no real classes: a class made as before", async () => {
	const players = await freshmen(300);
	const copy = helpers.deepCopy(players);
	Math.random = makeSeededRandom(9);
	await calibrateClass(players, 56);
	Math.random = makeSeededRandom(9);
	await calibrateClass(copy, 56, false, {
		year0: SEASON,
		realYears: new Set(),
		already: 0,
		alreadyReal: 0,
	});
	assert.deepEqual(
		players.map((p) => last(p.ratings)),
		copy.map((p) => last(p.ratings)),
	);
});

test("made-up pros only in draft years real classes don't fill", async () => {
	const players = await freshmen(300);
	const before = players.map((p) => last(p.ratings).ovr);
	// The first three drafts of this class real (15 + 7 + 4 of a pro class's
	// 56 places): the made-up pros are the 30 who'd go after them.
	await calibrateClass(players, 56, false, {
		year0: SEASON,
		realYears: new Set([SEASON, SEASON + 1, SEASON + 2]),
		already: 0,
		alreadyReal: 0,
	});
	assert.strictEqual(keptOvr(before, players), 30);

	// Real players of those classes in it take none of the places left; a
	// player from another draft class takes one.
	const again = await freshmen(300);
	const againBefore = again.map((p) => last(p.ratings).ovr);
	await calibrateClass(again, 56, false, {
		year0: SEASON,
		realYears: new Set([SEASON, SEASON + 1, SEASON + 2]),
		already: 12,
		alreadyReal: 10,
	});
	assert.strictEqual(keptOvr(againBefore, again), 28);
});

test("Fix College Classes: made-up pros who'd go in a real class's draft made non-pros, once", async () => {
	const { schools: all } = makeSchools();
	const schools = all.filter((_, i) => i % 4 === 0);
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	// Rosters made before the fix: no real classes yet.
	for (const p of await genRosters(schools)) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
	}
	assert.isFalse(await collegeClassesNeedFit(), "no real classes");

	// Next season's draft is a real class's.
	await addRealClass(SEASON + 1, 40);
	assert.isTrue(await collegeClassesNeedFit());
	const ovrBefore = new Map(
		(await collegeLevelPlayers()).map((p) => [p.pid, last(p.ratings).ovr]),
	);
	const fitted = await fitCollegeClasses();
	assert.isAbove(fitted, 0);
	const lowered = (await collegeLevelPlayers()).filter(
		(p) => last(p.ratings).ovr < ovrBefore.get(p.pid)!,
	);
	assert.strictEqual(lowered.length, fitted);
	for (const p of lowered) {
		assert.isFalse(!!p.real);
		assert.isDefined(p.school);
		// Not a class whose last draft is before next season's.
		assert.isAtLeast(p.school!.year0 + COLLEGE_SEASONS - 1, SEASON + 1);
	}
	assert.strictEqual(
		g.get("collegeClassesFitFrom"),
		SEASON - COLLEGE_SEASONS + 1,
	);
	assert.isFalse(await collegeClassesNeedFit(), "pressed once");
});
