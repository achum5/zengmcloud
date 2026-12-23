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
	applyForJob,
	coachMoodDeltas,
	bottomSchools,
	coachMoveError,
	evaluateCoach,
	expireJobOffers,
	fillOpenings,
	jobInterest,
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
	assert.include(m!.text, "I asked for ");
	assert.strictEqual(carousel.offers.length, 5);
	assert.strictEqual(collegeCarouselState(), "fired");
	// The letter waits on this device.
	assert.isTrue(await lock.unreadMessage());

	// Not his old school, nor one not on the list.
	assert.isDefined(await coachMoveError(s.sid));
	const other = schools.find((x) => !carousel.offers.includes(x.sid))!;
	assert.isDefined(await coachMoveError(other.sid));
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

test("interest: the odds they hire him, less the bigger the job", () => {
	assert.closeTo(jobInterest(44, 50), 0.5, 1e-9);
	assert.isBelow(jobInterest(60, 50), 0.05);
	assert.isAbove(jobInterest(50, 70), 0.9);
	// Never quite out of reach.
	assert.strictEqual(jobInterest(95, 30), 0.01);
});

test("the season ends: every opening with its interest in him, and offers from schools sure of him", async () => {
	const schools = await setUp();
	const s = schools[120]!;
	await coach(s);
	await grade(s.sid, 0.3, 4, { wins: 0.8, playoffs: 0.8, money: 0 });
	await evaluateCoach(SEASON);

	const m = await letter();
	assert.notInclude(m!.text, "fired");
	const carousel = g.get("collegeCarousel")!;
	const openings = new Map(
		carousel.openings!.map((row) => [row.sid, row.interest]),
	);
	assert.isAbove(openings.size, 20);
	assert.isFalse(openings.has(s.sid));
	assert.isAbove(carousel.offers.length, 0);
	assert.isAtMost(carousel.offers.length, 5);
	assert.strictEqual(collegeCarouselState(), "offers");
	for (const sid of carousel.offers) {
		assert.isAtLeast(
			(await idb.cache.schools.get(sid))!.prestige,
			s.prestige - 5,
		);
		assert.isAbove(openings.get(sid)!, 0.5);
	}

	// Without an offer or God Mode, no switching.
	const elsewhere = schools.find(
		(x) => x.sid !== s.sid && !carousel.offers.includes(x.sid),
	)!;
	assert.isDefined(await coachMoveError(elsewhere.sid));
	g.setWithoutSavingToDB("godMode", true);
	assert.isUndefined(await coachMoveError(elsewhere.sid));
	g.setWithoutSavingToDB("godMode", false);

	// Turning them down keeps his school and ends them.
	assert.isUndefined(await coachMoveError(s.sid));
	await collegeBoardAction({ type: "coach", sid: s.sid });
	assert.strictEqual(g.get("userSid"), s.sid);
	assert.isUndefined(collegeCarouselState());
});

// A coach with these openings, each as interested in him as given, and an
// offer from offerSid.
const withOpenings = async (
	schools: School[],
	interests: number[],
	fired = false,
) => {
	const s = schools[150]!;
	await coach(s);
	const openings = interests.map((interest, i) => ({
		sid: schools[200 + i]!.sid,
		interest,
	}));
	g.setWithoutSavingToDB("collegeCarousel", {
		season: SEASON,
		sid: s.sid,
		offers: [schools[140]!.sid],
		openings,
		...(fired ? { fired } : {}),
	});
	return { s, sids: openings.map((row) => row.sid) };
};
const agentLetter = async () =>
	(await idb.cache.messages.getAll()).find((m) => m.from === "Your agent");

test("he applies for up to 3 openings, and can take one back", async () => {
	const schools = await setUp();
	const { sids } = await withOpenings(schools, [0.5, 0.5, 0.5, 0.5]);
	for (const sid of sids.slice(0, 3)) {
		assert.isUndefined((await applyForJob(sid)).error);
	}
	assert.isDefined((await applyForJob(sids[3]!)).error);
	assert.isUndefined((await applyForJob(sids[0]!)).error);
	assert.isUndefined((await applyForJob(sids[3]!)).error);
	assert.deepEqual(g.get("collegeCarousel")!.applied, sids.slice(1));
	// Not a job that isn't open.
	assert.isDefined((await applyForJob(schools[0]!.sid)).error);
});

test("the pro playoffs end: the schools he applied to decide, and offers he let go are gone", async () => {
	const schools = await setUp();
	const { s, sids } = await withOpenings(schools, [1, 0, 1]);
	await applyForJob(sids[0]!);
	await applyForJob(sids[1]!);
	await fillOpenings();
	const carousel = g.get("collegeCarousel")!;
	assert.deepEqual(carousel.offers, [sids[0]]);
	assert.isUndefined(carousel.openings);
	assert.strictEqual(collegeCarouselState(), "offers");
	const m = (await agentLetter())!;
	assert.strictEqual(m.subject, "You got the job");
	assert.include(m.text, schools[200]!.region);
	assert.include(m.text, `${schools[201]!.region} hired someone else`);
	assert.strictEqual(m.tid, schoolTid(s.sid));

	// His till the pro draft.
	await expireJobOffers();
	assert.deepEqual(g.get("collegeCarousel")!.offers, []);
	assert.isUndefined(collegeCarouselState());
});

test("nobody he applied to wants him: his sure offer is gone too", async () => {
	const schools = await setUp();
	const { sids } = await withOpenings(schools, [0]);
	await applyForJob(sids[0]!);
	await fillOpenings();
	assert.deepEqual(g.get("collegeCarousel")!.offers, []);
	assert.strictEqual((await agentLetter())!.subject, "You didn't get the job");
});

test("never applied: the openings just close", async () => {
	const schools = await setUp();
	await withOpenings(schools, [0.9]);
	await fillOpenings();
	assert.deepEqual(g.get("collegeCarousel")!.offers, []);
	assert.isUndefined(await agentLetter());
});

test("fired, he can apply and wait; turned down, only the smallest programs are left", async () => {
	const schools = await setUp();
	const { sids } = await withOpenings(schools, [0], true);
	assert.strictEqual(collegeCarouselState(), "fired");
	await applyForJob(sids[0]!);
	assert.strictEqual(collegeCarouselState(), "offers");
	await fillOpenings();
	const carousel = g.get("collegeCarousel")!;
	assert.strictEqual(collegeCarouselState(), "fired");
	assert.deepEqual(
		carousel.offers,
		schools.slice(0, 5).map((x) => x.sid),
	);
	assert.isDefined(await coachMoveError(sids[0]));
	assert.isUndefined(await coachMoveError(carousel.offers[0]));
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

// Coach and Follow, switched any time (Alex 12-08): a coach who follows
// stops coaching (the computer runs his school) and keeps it to go back to.
test("a coach follows his school any time, and goes back to it", async () => {
	const schools = await setUp();
	const s = schools[100]!;
	await coach(s);
	const mood = { wins: 0.4, playoffs: -0.2, money: 0 };
	const ts = (await schoolSeasonOf(s.sid, SEASON))!;
	ts.ownerMood = { ...mood };
	await putSchoolSeason(ts);

	// Following needs no God Mode, and the computer takes over.
	assert.isUndefined(await coachMoveError(undefined));
	assert.isUndefined(
		(await collegeBoardAction({ type: "coach", sid: undefined })).error,
	);
	assert.isUndefined(g.get("userSid"));
	assert.deepEqual(g.get("collegeUserSids"), []);
	assert.strictEqual(g.get("followSid"), s.sid);
	// (His mood kept as it was.)
	assert.deepEqual((await schoolSeasonOf(s.sid, SEASON))!.ownerMood, mood);

	// Another school: not without God Mode. His own: yes.
	const other = schools[300]!;
	assert.isDefined(await coachMoveError(other.sid));
	g.setWithoutSavingToDB("godMode", true);
	assert.isUndefined(await coachMoveError(other.sid));
	g.setWithoutSavingToDB("godMode", false);
	assert.isUndefined(await coachMoveError(s.sid));
	const grace = (await idb.cache.schools.get(s.sid))!.gracePeriodEnd;
	assert.isUndefined(
		(await collegeBoardAction({ type: "coach", sid: s.sid })).error,
	);
	assert.strictEqual(g.get("userSid"), s.sid);
	assert.deepEqual(g.get("collegeUserSids"), [s.sid]);
	// No fresh start: same mood, same grace period.
	assert.deepEqual((await schoolSeasonOf(s.sid, SEASON))!.ownerMood, mood);
	assert.strictEqual(
		(await idb.cache.schools.get(s.sid))!.gracePeriodEnd,
		grace,
	);
});

test("Coach picked by mistake: following it the same season leaves no history", async () => {
	const schools = await setUp();
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	g.setWithoutSavingToDB("collegeUserSids", []);
	g.setWithoutSavingToDB("userSidHistory", []);
	const s = schools[40]!;
	assert.isUndefined(
		(await collegeBoardAction({ type: "coach", sid: s.sid })).error,
	);
	assert.isUndefined(
		(await collegeBoardAction({ type: "coach", sid: undefined })).error,
	);
	assert.deepEqual(getUserSidHistory(), [
		{ start: SEASON, sid: undefined, left: s.sid },
	]);
	// His to go back to; anywhere else, only the worst few will have him.
	assert.isUndefined(await coachMoveError(s.sid));
	const bottom = await bottomSchools();
	const top = schools.find((x) => x.sid !== s.sid && !bottom.includes(x.sid))!;
	assert.isDefined(await coachMoveError(top.sid));
});

// Alex 12-08: only bad schools hire you, God Mode aside (BBGM's Switch Team
// for a GM with no team: the 5 worst).
test("following, he can coach only one of the worst schools", async () => {
	const schools = await setUp();
	g.setWithoutSavingToDB("collegeUserSids", []);
	g.setWithoutSavingToDB("userSidHistory", []);
	g.setWithoutSavingToDB("userSid", undefined);
	// Nothing picked yet: any school, as a new league's team.
	g.setWithoutSavingToDB("followSid", undefined);
	assert.isUndefined(await coachMoveError(schools[300]!.sid));
	g.setWithoutSavingToDB("followSid", schools[0]!.sid);

	const bottom = await bottomSchools();
	assert.strictEqual(bottom.length, 5);
	// The smallest programs when no one has played (prestige breaks ties).
	const maxBottom = Math.max(
		...bottom.map((sid) => schools.find((x) => x.sid === sid)!.prestige),
	);
	const below = schools.filter((x) => x.prestige < maxBottom);
	assert.isAtMost(below.length, 4);
	for (const sid of bottom) {
		assert.isUndefined(await coachMoveError(sid));
	}
	const other = schools.find((x) => !bottom.includes(x.sid))!;
	assert.strictEqual(
		await coachMoveError(other.sid),
		"Only the worst schools will hire you unless you enable God Mode.",
	);
	assert.isDefined(
		(await collegeBoardAction({ type: "coach", sid: other.sid })).error,
	);
	g.setWithoutSavingToDB("godMode", true);
	assert.isUndefined(await coachMoveError(other.sid));
	g.setWithoutSavingToDB("godMode", false);
	assert.isUndefined(
		(await collegeBoardAction({ type: "coach", sid: bottom[0]! })).error,
	);
	assert.strictEqual(g.get("userSid"), bottom[0]);
});

test("fired, he can follow, and then coach only a school that wants him", async () => {
	const schools = await setUp();
	const s = schools[200]!;
	await coach(s);
	const offer = schools[20]!.sid;
	g.setWithoutSavingToDB("collegeCarousel", {
		season: SEASON,
		sid: s.sid,
		offers: [offer],
		fired: true,
	});
	assert.isUndefined(
		(await collegeBoardAction({ type: "coach", sid: undefined })).error,
	);
	assert.isUndefined(g.get("userSid"));
	assert.isTrue(g.get("collegeCarousel")!.fired);
	assert.isDefined(await coachMoveError(s.sid));
	assert.isDefined(await coachMoveError(schools[300]!.sid));
	assert.isUndefined(await coachMoveError(offer));
});
