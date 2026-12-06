import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import {
	freshSchoolSeason,
	putSchoolSeason,
	schoolSeasonOf,
} from "../../../test/college/schoolSeasons.ts";
import { PHASE } from "../../../common/constants.ts";
import { schoolTid } from "../../../common/college.ts";
import type { School } from "../../../common/collegeTypes.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { STORES } from "../../db/Cache.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g, lock } from "../../util/index.ts";
import { collegeCarouselState } from "../../util/collegeCarouselState.ts";
import { collegeBoardAction } from "./actions.ts";
import {
	coachMoodDeltas,
	coachMoveError,
	evaluateCoach,
	expireJobOffers,
	MOOD_SCALES,
} from "./carousel.ts";
import { makeSchools } from "./setup.ts";
import { getUserSidHistory } from "./userSidHistory.ts";

const SEASON = 2030;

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

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(7);
	return () => {
		Math.random = realRandom;
	};
});

// Every school, each with a season row graded `grade` (the coached one's
// set by the test).
const setUp = async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("startingSeason", SEASON - 10);
	g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("budget", false);
	g.setWithoutSavingToDB("godMode", false);
	const { schools } = makeSchools();
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	await resetCache({});
	for (const s of schools) {
		s.adGrades = [
			{ season: SEASON, wins: 0, postseason: 0, grade: (s.sid % 7) - 3 },
		];
		await idb.cache.schools.put(s);
		await putSchoolSeason(
			freshSchoolSeason(SEASON, s.sid, s.cid, s.prestige) as any,
		);
	}
	return schools.sort((a, b) => a.prestige - b.prestige);
};

const coach = async (s: School) => {
	g.setWithoutSavingToDB("collegeUserSids", [s.sid]);
	g.setWithoutSavingToDB("userSid", s.sid);
	g.setWithoutSavingToDB("userSidHistory", [{ start: SEASON - 5, sid: s.sid }]);
};

const grade = async (
	sid: number,
	wins: number,
	postseason: number,
	mood?: { wins: number; playoffs: number; money: number },
) => {
	const s = (await idb.cache.schools.get(sid))!;
	s.adGrades = [{ season: SEASON, wins, postseason, grade: 0 }];
	s.gracePeriodEnd = SEASON - 3;
	await idb.cache.schools.put(s);
	if (mood) {
		const ts = (await schoolSeasonOf(sid, SEASON))!;
		ts.ownerMood = mood;
		await putSchoolSeason(ts);
	}
};

const letter = async () =>
	(await idb.cache.messages.getAll()).find(
		(m) => m.from === "The Athletic Director",
	);

test("mood deltas: the AD's grades on BBGM's scales, money only with Budget on", () => {
	const deltas = coachMoodDeltas(
		{ wins: 0.2, postseason: 10, money: 4000 },
		false,
	);
	assert.closeTo(deltas.wins, 0.2 * MOOD_SCALES.wins, 1e-9);
	assert.strictEqual(deltas.playoffs, MOOD_SCALES.playoffsMax);
	assert.strictEqual(deltas.money, 0);
	const withBudget = coachMoodDeltas(
		{ wins: -0.1, postseason: -1, money: -4000 },
		true,
	);
	assert.closeTo(withBudget.playoffs, -MOOD_SCALES.playoffs, 1e-9);
	assert.isBelow(withBudget.money, 0);
});

test("grace period: too early to judge, mood unchanged", async () => {
	const schools = await setUp();
	const s = schools[200]!;
	await coach(s);
	await evaluateCoach(SEASON);
	const m = await letter();
	assert.include(m!.text, "It's too early to judge you.");
	assert.strictEqual(m!.tid, schoolTid(s.sid));
	const ts = await schoolSeasonOf(s.sid, SEASON);
	assert.deepEqual(ts!.ownerMood, { wins: 0, playoffs: 0, money: 0 });
	assert.strictEqual(
		(await idb.cache.schools.get(s.sid))!.gracePeriodEnd,
		SEASON + 2,
	);
	assert.notStrictEqual(g.get("collegeCarousel")?.fired, true);

	// Once a season.
	await evaluateCoach(SEASON);
	assert.strictEqual(
		(await idb.cache.messages.getAll()).filter(
			(row) => row.from === "The Athletic Director",
		).length,
		1,
	);
});

test("fired at -1: the letter, the play menu's new school, and only a school that would take him", async () => {
	const schools = await setUp();
	const s = schools[300]!;
	await coach(s);
	await grade(s.sid, -0.2, -3, { wins: -0.4, playoffs: -0.5, money: 0 });
	await evaluateCoach(SEASON);

	const m = await letter();
	assert.include(m!.text, "You're fired.");
	assert.include(m!.text, "new_team/college");
	const carousel = g.get("collegeCarousel")!;
	assert.isTrue(carousel.fired);
	assert.strictEqual(carousel.offers.length, 5);
	assert.strictEqual(collegeCarouselState(), "fired");
	// The letter waits on this device.
	assert.isTrue(await lock.unreadMessage());

	// Not his old school, nor one not on the list.
	assert.isDefined(coachMoveError(s.sid));
	const other = schools.find((x) => !carousel.offers.includes(x.sid))!;
	assert.isDefined(coachMoveError(other.sid));
	// Offers are a step down.
	for (const sid of carousel.offers) {
		assert.isBelow((await idb.cache.schools.get(sid))!.prestige, s.prestige);
	}

	// He picks one: a new job next season.
	const sid = carousel.offers[0]!;
	const result = await collegeBoardAction({ type: "coach", sid });
	assert.isUndefined(result.error);
	assert.strictEqual(g.get("userSid"), sid);
	assert.deepEqual(g.get("collegeUserSids"), [sid]);
	assert.isUndefined(collegeCarouselState());
	assert.strictEqual(
		(await idb.cache.schools.get(sid))!.gracePeriodEnd,
		SEASON + 3,
	);
	const history = getUserSidHistory();
	assert.deepEqual(history.at(-1), { start: SEASON + 1, sid });
	assert.deepEqual((await schoolSeasonOf(s.sid, SEASON))!.ownerMood, {
		wins: 0,
		playoffs: 0,
		money: 0,
	});
});

test("offers: a coach who beat what his program expects, until the pro draft", async () => {
	const schools = await setUp();
	const s = schools[120]!;
	await coach(s);
	await grade(s.sid, 0.3, 4, { wins: 0.8, playoffs: 0.8, money: 0 });
	await evaluateCoach(SEASON);

	const m = await letter();
	assert.notInclude(m!.text, "fired");
	const carousel = g.get("collegeCarousel")!;
	assert.isAbove(carousel.offers.length, 0);
	assert.isAtMost(carousel.offers.length, 5);
	assert.strictEqual(collegeCarouselState(), "offers");
	for (const sid of carousel.offers) {
		assert.isAtLeast(
			(await idb.cache.schools.get(sid))!.prestige,
			s.prestige - 5,
		);
	}

	// Without an offer or God Mode, no switching.
	const elsewhere = schools.find(
		(x) => x.sid !== s.sid && !carousel.offers.includes(x.sid),
	)!;
	assert.isDefined(coachMoveError(elsewhere.sid));
	g.setWithoutSavingToDB("godMode", true);
	assert.isUndefined(coachMoveError(elsewhere.sid));
	g.setWithoutSavingToDB("godMode", false);

	// Turning them down keeps his school and ends them.
	assert.isUndefined(coachMoveError(s.sid));
	await collegeBoardAction({ type: "coach", sid: s.sid });
	assert.strictEqual(g.get("userSid"), s.sid);
	assert.isUndefined(collegeCarouselState());
});

test("offers run out at the pro draft", async () => {
	const schools = await setUp();
	const s = schools[150]!;
	await coach(s);
	g.setWithoutSavingToDB("collegeCarousel", {
		season: SEASON,
		sid: s.sid,
		offers: [schools[200]!.sid],
	});
	await expireJobOffers();
	assert.deepEqual(g.get("collegeCarousel")!.offers, []);
});

test("two coaches: no letter, as BBGM's multi-team mode", async () => {
	const schools = await setUp();
	await coach(schools[10]!);
	g.setWithoutSavingToDB("collegeUserSids", [
		schools[10]!.sid,
		schools[20]!.sid,
	]);
	await evaluateCoach(SEASON);
	assert.isUndefined(await letter());
});

test("a school's letter waits only on its coach's device", async () => {
	const schools = await setUp();
	await coach(schools[50]!);
	await idb.cache.messages.add({
		read: false,
		from: "The Athletic Director",
		year: SEASON,
		text: "",
		tid: schoolTid(schools[60]!.sid),
	});
	assert.isFalse(await lock.unreadMessage());
});
