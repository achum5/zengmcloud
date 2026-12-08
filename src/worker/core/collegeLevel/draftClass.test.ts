import { assert, beforeEach, test } from "vitest";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import {
	collegeFeedsDraft,
	LEAVERS_BY_YEAR,
	overseasTarget,
	pickOverseas,
	projectedDraftYears,
	splitLeavers,
} from "./draftClass.ts";

// Which draft classes college fills, and how its leavers split between the
// class, school and retirement.

beforeEach(() => {
	resetG();
	g.setWithoutSavingToDB("season", 2026);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("collegeDraftFrom", 2026);
});

test("college fills classes from the season the schools arrived, never real ones", () => {
	assert.isTrue(collegeFeedsDraft(2026, []));
	assert.isTrue(collegeFeedsDraft(2028, [{}, { real: false }]));
	assert.isFalse(collegeFeedsDraft(2025, []));
	assert.isFalse(collegeFeedsDraft(2026, [{}, { real: true }]));

	g.setWithoutSavingToDB("collegeDraftFrom", undefined);
	assert.isFalse(collegeFeedsDraft(2026, []));

	g.setWithoutSavingToDB("collegeDraftFrom", 2026);
	g.setWithoutSavingToDB("collegeLevel", false);
	assert.isFalse(collegeFeedsDraft(2026, []));
});

test("a league can have college replace real classes", () => {
	g.setWithoutSavingToDB("collegeReplaceRealClasses", true);
	assert.isTrue(collegeFeedsDraft(2026, [{}, { real: true }]));
	assert.isFalse(collegeFeedsDraft(2025, [{ real: true }]));
	g.setWithoutSavingToDB("collegeReplaceRealClasses", false);
	assert.isFalse(collegeFeedsDraft(2026, [{}, { real: true }]));
});

test("projected draft years: the best of a class leave first, the rest as seniors", () => {
	g.setWithoutSavingToDB("collegeDepartureRate", 1);
	// A freshman class of 100 (first season 2026) and a class of 100 in its
	// last season (first season 2022).
	const freshmen = Array.from({ length: 100 }, (_, i) => ({
		value: 100 - i,
		school: { year0: 2026 },
	}));
	const seniors = Array.from({ length: 100 }, (_, i) => ({
		value: 100 - i,
		school: { year0: 2022 },
	}));
	const out = projectedDraftYears([...freshmen, ...seniors], 2026, 56);
	const years = freshmen.map((p) => out.get(p)!.draftYear);
	// Non-decreasing: a better player never goes later.
	for (let i = 1; i < years.length; i++) {
		assert.isAtMost(years[i - 1]!, years[i]!);
	}
	// As many as usually go after their first season (LEAVERS_BY_YEAR).
	const firstYear = years.filter((year) => year === 2026).length;
	assert.strictEqual(firstYear, LEAVERS_BY_YEAR[0]);
	// Everyone else is gone by his last season.
	assert.strictEqual(Math.max(...years), 2030);
	assert.isTrue(out.get(freshmen.at(-1)!)!.senior);
	assert.isFalse(out.get(freshmen[0]!)!.senior);
	// The last-season class all leave this season.
	for (const p of seniors) {
		assert.strictEqual(out.get(p)!.draftYear, 2026);
		assert.isTrue(out.get(p)!.senior);
	}

	// After this season's draft, this season's freshmen are a year on.
	const later = projectedDraftYears(freshmen, 2027, 56);
	assert.strictEqual(
		Math.min(...freshmen.map((p) => later.get(p)!.draftYear)),
		2027,
	);
});

test("projected draft years: a high school recruit is in the class he enrolls with", () => {
	g.setWithoutSavingToDB("collegeDepartureRate", 1);
	// This season's recruits (enrolling 2027), signed or not, and a transfer
	// in the portal (in his school's class).
	const recruits = Array.from({ length: 100 }, (_, i) => ({
		value: 100 - i,
		recruit: { season: 2026 },
	}));
	const transfer = {
		value: 200,
		recruit: { season: 2026, transfer: true },
	};
	const out = projectedDraftYears([...recruits, transfer], 2027, 56);
	// The phenoms are projected one-and-dones, the rest as their class goes.
	assert.strictEqual(out.get(recruits[0]!)!.draftYear, 2027);
	assert.strictEqual(
		recruits.filter((p) => out.get(p)!.draftYear === 2027).length,
		LEAVERS_BY_YEAR[0],
	);
	assert.strictEqual(out.get(recruits.at(-1)!)!.draftYear, 2031);
	assert.isFalse(out.has(transfer));
});

test("the overseas share is about 1 in 5 of a class", () => {
	// 2 rounds, 30 teams: a class of 70.
	assert.strictEqual(overseasTarget(), 14);
});

test("declared underclassmen make the class first, then the best seniors", () => {
	const leaver = (value: number, senior: boolean) => ({
		p: { value, school: {} },
		senior,
	});
	const leavers = [
		leaver(40, true),
		leaver(70, false),
		leaver(50, true),
		leaver(45, false),
		leaver(65, false),
		leaver(60, true),
	];
	// A class of 70 with 66 overseas prospects in it: room for 4.
	const classPlayers = Array.from({ length: 66 }, () => ({}));
	const { toDraft, withdraw, retire } = splitLeavers(leavers, classPlayers);
	assert.deepStrictEqual(
		toDraft.map((row) => row.p.value),
		[70, 65, 60, 45],
	);
	assert.deepStrictEqual(withdraw, []);
	assert.deepStrictEqual(
		retire.map((row) => row.p.value),
		[50, 40],
	);

	// Room for 2: the third underclassman withdraws.
	const fuller = Array.from({ length: 68 }, () => ({}));
	const split = splitLeavers(leavers, fuller);
	assert.deepStrictEqual(
		split.toDraft.map((row) => row.p.value),
		[70, 65],
	);
	assert.deepStrictEqual(
		split.withdraw.map((row) => row.p.value),
		[45],
	);

	// College players already in the class don't take up room.
	const withCollege = [...classPlayers, { school: {} }, { school: {} }];
	assert.strictEqual(splitLeavers(leavers, withCollege).toDraft.length, 4);
});

test("the overseas pick keeps n, and leans international", () => {
	const make = (loc: string) => ({ born: { loc, year: 2005 } }) as any;
	const players = [
		...Array.from({ length: 50 }, () => make("Houston, TX")),
		...Array.from({ length: 50 }, () => make("Lyon, France")),
	];
	const { kept, dropped } = pickOverseas(players, 20);
	assert.strictEqual(kept.length, 20);
	assert.strictEqual(dropped.length, 80);
	const international = kept.filter((p) => p.born.loc.endsWith("France"));
	assert.isAbove(international.length, 12);
});
