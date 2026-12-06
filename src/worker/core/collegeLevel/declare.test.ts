import { assert, beforeEach, test } from "vitest";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import {
	chanceAtOffer,
	draftOdds,
	rankBoard,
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
		pid = value,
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
	assert.isBelow(chanceAtOffer(late, 1000, 2000), late.chance - 0.2);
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
