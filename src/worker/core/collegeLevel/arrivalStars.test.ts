import { assert, beforeEach, test } from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { placeClass, starsForArrivalClasses } from "./setup.ts";

// High school stars for the classes at school when the schools arrive: each
// class ranked whole, as a recruiting service ranks one (Alex, 2026-12-09:
// "why is 90% of the class a 5 star?" - each class had ~58 five-stars, every
// real prospect one).

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(3);
	resetG();
	g.setWithoutSavingToDB("season", 2026);
	return () => {
		Math.random = realRandom;
	};
});

const FROM = 2026;
const CLASS_SIZE = 1460;

let nextPid = 0;
// A player of the class enrolled in `year0`, his ratings as of now (FROM),
// by how good he was as a freshman: ovr at 19 plus what an average player
// gains since.
const atSchool = (year0: number, ovrAt19: number, real = false) => ({
	pid: nextPid++,
	born: { year: year0 - 19, loc: "" },
	college: "",
	draft: { round: 0, pick: 0, year: year0 + 4, tid: -1, originalTid: -1 },
	ratings: [{ season: FROM, ovr: ovrAt19 + 4 * (FROM - year0) }],
	real,
	school: { sid: 0, year0 },
});
// One of the class of `year0` drafted out of college before the schools
// arrived, his ratings on draft day.
const wentPro = (year0: number, ovrAt19: number, draftYear: number) => ({
	pid: nextPid++,
	born: { year: year0 - 19, loc: "" },
	college: "Duke",
	draft: { round: 1, pick: 1, year: draftYear, tid: 0, originalTid: 0 },
	ratings: [{ season: draftYear, ovr: ovrAt19 + 4 * (draftYear - year0) }],
	real: true,
});

const count = (stars: Map<number, number>, pids: number[], n: number) =>
	pids.filter((pid) => stars.get(pid) === n).length;

test("a whole class has about 30 five-stars, whoever they are", () => {
	// A freshman class of 1,000 on rosters: 40 real prospects (the best of
	// it, ranked among themselves before), the rest made up.
	const real = Array.from({ length: 40 }, (_, i) =>
		atSchool(FROM, 45 - i / 4, true),
	);
	const madeUp = Array.from({ length: 960 }, (_, i) =>
		atSchool(FROM, 40 - i / 30),
	);
	const players = [...real, ...madeUp] as any[];
	const stars = starsForArrivalClasses(players, FROM, CLASS_SIZE);
	const pids = players.map((p) => p.pid);
	assert.strictEqual(count(stars, pids, 5), 30);
	assert.strictEqual(count(stars, pids, 4), 270);
	assert.strictEqual(count(stars, pids, 3), 700);
	// Not every real prospect.
	assert.isBelow(
		count(
			stars,
			real.map((p) => p.pid),
			5,
		),
		real.length,
	);
});

test("an older class's stars count the classmates gone pro", () => {
	// Sophomores: the 20 best of the class were drafted last June.
	const gone = Array.from({ length: 20 }, (_, i) =>
		wentPro(FROM - 1, 56 - i / 4, FROM - 1),
	);
	const stayed = Array.from({ length: 1000 }, (_, i) =>
		atSchool(FROM - 1, 44 - i / 30),
	);
	const players = [...gone, ...stayed] as any[];
	const stars = starsForArrivalClasses(players, FROM, CLASS_SIZE);
	const pids = stayed.map((p) => p.pid);
	// The 10 left of the class's 30 (the services' error moves a few).
	const fives = count(stars, pids, 5);
	assert.isAtLeast(fives, 6);
	assert.isAtMost(fives, 14);
	// Nothing for the pros, who aren't at school.
	assert.isFalse(stars.has(gone[0]!.pid));
});

test("players placed with no class rank (walk-ons) get no stars", () => {
	const p = { tid: -1, draft: { year: 0 }, ratings: [{ season: FROM }] };
	placeClass([p as any], [{ sid: 3, prestige: 0 }], new Map([[3, 1]]), FROM);
	assert.strictEqual((p as any).school.sid, 3);
	assert.isUndefined((p as any).school.stars);
});
