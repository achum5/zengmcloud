import { assert, beforeEach, test } from "vitest";
import { resetG } from "../../../test/helpers.ts";
import { draftStockText } from "../../../common/college.ts";
import { g } from "../../util/index.ts";
import {
	chanceAtOffer,
	draftOdds,
	rankBoard,
	seenPick,
	turnOnDeclarers,
} from "./declare.ts";

// Each college player's chance of leaving for the draft (declare.ts).

beforeEach(() => {
	resetG();
	g.setWithoutSavingToDB("season", 2026);
	g.setWithoutSavingToDB("numActiveTeams", 30);
	g.setWithoutSavingToDB("collegeDepartureRate", 1);
});

const player = (
	value: number,
	{
		pid = 1,
		traits = [] as any[],
		ovr = 50,
		pot = 55,
		injured = 0,
		sid = 1,
	} = {},
) => ({
	pid,
	value,
	moodTraits: traits,
	injury: { type: "Healthy", gamesRemaining: injured },
	ratings: [{ ovr, pot }] as any,
	school: { sid, year0: 2025 },
});

const noRank = () => undefined;

test("projected top picks are near-certain, the second round mostly goes back", () => {
	const at = (pick: number, year = 2) =>
		draftOdds(player(50), pick, year, noRank).chance;
	assert.isAbove(at(1), 0.99);
	assert.isAbove(at(5), 0.99);
	assert.isAbove(at(10), 0.97);
	assert.approximately(at(30), 0.75, 0.03);
	assert.isBelow(at(50), 0.2);
	assert.isBelow(at(120), 0.02);
	// Never better the later he's projected.
	let last = 1;
	for (let pick = 1; pick <= 200; pick++) {
		const chance = at(pick);
		assert.isAtMost(chance, last + 1e-12);
		last = chance;
	}
	// Older at the same pick: a bit more likely to go.
	assert.isAbove(at(30, 4), at(30, 1));
});

test("declaring includes testing the waters, most for borderline juniors", () => {
	const odds = (pick: number, year: number) =>
		draftOdds(player(50), pick, year, noRank);
	for (const pick of [1, 20, 40, 80, 150]) {
		assert.isAtLeast(odds(pick, 3).declare, odds(pick, 3).chance);
	}
	assert.isAbove(odds(45, 3).declare - odds(45, 3).chance, 0.12);
	assert.isAbove(
		odds(45, 3).declare - odds(45, 3).chance,
		odds(45, 1).declare - odds(45, 1).chance,
	);
	assert.isBelow(odds(250, 3).declare, 0.03);
});

test("mood traits, his school, an injury and NIL move the odds, the top picks barely", () => {
	const base = draftOdds(player(50), 30, 2, noRank).chance;
	const loyal = draftOdds(player(50, { traits: ["L"] }), 30, 2, noRank);
	assert.isBelow(loyal.chance, base - 0.1);
	assert.deepEqual(
		loyal.why.map((row) => row.text),
		["Loyal to his school"],
	);
	assert.isAbove(
		draftOdds(player(50, { traits: ["F"] }), 30, 2, noRank).chance,
		base,
	);
	// Money: first-round money pulls, second-round money doesn't.
	assert.isAbove(
		draftOdds(player(50, { traits: ["$"] }), 20, 2, noRank).chance,
		draftOdds(player(50), 20, 2, noRank).chance,
	);
	assert.isBelow(
		draftOdds(player(50, { traits: ["$"] }), 45, 2, noRank).chance,
		draftOdds(player(50), 45, 2, noRank).chance,
	);
	// Winning: only at a ranked school.
	const winner = player(50, { traits: ["W"] });
	assert.strictEqual(draftOdds(winner, 30, 2, noRank).chance, base);
	assert.isBelow(draftOdds(winner, 30, 2, () => 4).chance, base);
	assert.isBelow(
		draftOdds(player(50, { injured: 40 }), 30, 2, noRank).chance,
		base,
	);

	// NIL: twice his ask keeps a projected late first sometimes, a top pick
	// almost never.
	const late = draftOdds(player(50), 30, 2, noRank);
	assert.approximately(chanceAtOffer(late, 1000), late.chance, 1e-9);
	assert.isBelow(chanceAtOffer(late, 1000, 2000), late.chance - 0.15);
	const top = draftOdds(player(50, { traits: ["L", "W"] }), 2, 1, () => 1);
	assert.isAbove(top.chance, 0.97);
	assert.isAbove(chanceAtOffer(top, 1000, 3000), 0.9);
});

test("the board: each one's pick is the players above him expected in the draft", () => {
	const rows = [
		{ p: player(90, { pid: 1 }) },
		{ p: player(80, { pid: 2 }), year: 1 },
		{ p: player(70, { pid: 3 }), year: 3 },
		{ p: player(60, { pid: 4 }) },
		{ p: player(50, { pid: 5 }), year: 2 },
	];
	const odds = rankBoard(rows, noRank);
	// Those sure to be in have no odds.
	assert.isFalse(odds.has(1));
	assert.strictEqual(odds.get(2)!.pick, 2);
	assert.approximately(odds.get(3)!.pick, 2 + odds.get(2)!.chance, 1e-9);
	assert.approximately(
		odds.get(5)!.pick,
		3 + odds.get(2)!.chance + odds.get(3)!.chance,
		1e-9,
	);
	// Once declarations are in, only those who declared count.
	const after = rankBoard(rows, noRank, new Set([5]));
	assert.deepEqual([...after.keys()], [5]);
	assert.strictEqual(after.get(5)!.pick, 3);
});

test("about the real number of underclassmen go, nearly all of the best", () => {
	// A board like a real one: 14 overseas, the best 300 underclassmen
	// spread over four classes, seniors.
	const rows: { p: ReturnType<typeof player>; year?: number }[] = [];
	let pid = 0;
	for (let i = 0; i < 14; i++) {
		rows.push({ p: player(70 - i * 2, { pid: pid++ }) });
	}
	for (let i = 0; i < 40; i++) {
		rows.push({ p: player(68 - i, { pid: pid++ }) });
	}
	for (let i = 0; i < 300; i++) {
		rows.push({ p: player(75 - i * 0.2, { pid: pid++ }), year: 1 + (i % 4) });
	}
	const odds = rankBoard(rows, noRank);
	let expected = 0;
	for (const o of odds.values()) {
		expected += o.chance;
	}
	// 2025-26: 26-32 college early entrants left in the draft (a board
	// this full of underclassmen at the top sends a few more).
	assert.isAbove(expected, 20);
	assert.isBelow(expected, 50);
});

test("turning the college level on: the best of a class have mostly gone", () => {
	const rows = Array.from({ length: 200 }, (_, i) => ({
		p: player(200 - i),
		year: 1,
	}));
	let top = 0;
	let rest = 0;
	for (let trial = 0; trial < 50; trial++) {
		const gone = new Set(turnOnDeclarers(rows));
		top += [...gone].filter((p) => p.value > 195).length;
		rest += [...gone].filter((p) => p.value <= 150).length;
	}
	assert.isAbove(top / 50, 4.5);
	assert.isBelow(rest / 50, 1);
});

test("a pitch moves a second-rounder more than a late first, a lottery pick hardly at all", () => {
	const pull = (pick: number) => {
		const odds = draftOdds(player(50), pick, 2, noRank);
		return odds.chance - chanceAtOffer(odds, 1000, 3000);
	};
	// A lottery pick offered three times his ask still goes 99 times in 100.
	const lottery = draftOdds(player(50), 8, 2, noRank);
	assert.isAbove(chanceAtOffer(lottery, 1000, 3000), 0.985);
	assert.isBelow(pull(8), 0.01);
	assert.isAbove(pull(30), 0.15);
	assert.isAbove(pull(40), pull(25));
});

test("age, minutes, NIL and family nudge the borderline ones", () => {
	const base = draftOdds(player(50, { pid: 1 }), 40, 2, noRank).chance;
	const old = draftOdds(
		{ ...player(50, { pid: 1 }), born: { year: 2003 } },
		40,
		2,
		noRank,
	);
	assert.isAbove(old.chance, base);
	assert.include(
		old.why.map((row) => row.text),
		"Old for a prospect",
	);
	assert.isBelow(
		draftOdds(player(50, { pid: 1 }), 40, 2, noRank, 9).chance,
		base,
	);
	const paid = {
		...player(50, { pid: 1 }),
		school: { sid: 1, year0: 2025, nil: 2000 },
	};
	assert.isBelow(draftOdds(paid, 40, 2, noRank).chance, base);
	// (Second-round money only: a first-rounder's NIL doesn't hold him.)
	assert.strictEqual(
		draftOdds(paid, 20, 2, noRank).chance,
		draftOdds(player(50, { pid: 1 }), 20, 2, noRank).chance,
	);
	// One in ten families could use the money, fixed per player.
	let family = 0;
	for (let pid = 0; pid < 1000; pid++) {
		const why = draftOdds(player(50, { pid }), 40, 2, noRank).why;
		if (why.some((row) => row.text === "His family could use the money")) {
			family += 1;
		}
	}
	assert.approximately(family, 100, 40);
});

test("draft stock as a board says it", () => {
	const text = (pick: number) => draftStockText(pick, 30, 2);
	assert.strictEqual(text(3), "top 5");
	assert.strictEqual(text(12), "lottery");
	assert.strictEqual(text(18), "mid first round");
	assert.strictEqual(text(27), "late first round");
	assert.strictEqual(text(38), "early second round");
	assert.strictEqual(text(55), "late second round");
	assert.strictEqual(text(61), "undrafted");
});

test("before the combine he sees his pick within about a fifth, the top ones close", () => {
	const at = (fuzz: number, pick: number) =>
		seenPick({ ratings: [{ fuzz }] as any }, pick);
	assert.strictEqual(at(0, 30), 30);
	// Overrated by the scouts, he looks better than he is.
	assert.isBelow(at(5, 30), 30);
	assert.isAbove(at(-5, 30), 30);
	assert.approximately(at(5, 30), 30 * Math.exp(-0.2), 1e-9);
	// Never past two and a half steps.
	assert.strictEqual(at(40, 30), at(12.5, 30));
	assert.isBelow(at(-12.5, 3), 5);
	assert.isAtLeast(at(12.5, 1), 1);
});
