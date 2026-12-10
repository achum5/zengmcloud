import { assert, test } from "vitest";
import {
	FUTURES_LADDER,
	FUTURES_TOP_PRICE,
	futuresOverround,
	holdBoard,
	priceBoard,
	priceHeld,
} from "./futuresPricing.ts";

const implied = (a: number) => (a > 0 ? 100 / (a + 100) : -a / (-a + 100));

// A board shaped like a real one: a few contenders, a long tail.
const board = (n: number) => {
	const raw = Array.from({ length: n }, (_, i) => Math.exp(-0.45 * i));
	const sum = raw.reduce((s, x) => s + x, 0);
	return new Map(raw.map((x, i) => [i, x / sum]));
};

test("board totals match the real boards they were measured off", () => {
	// Finals, conference finals, a preseason division, the play-in, the
	// NCAA field, a preseason title board.
	assert.approximately(futuresOverround(2, 0), 1.045, 0.005);
	assert.approximately(futuresOverround(4, 0), 1.07, 0.02);
	assert.approximately(futuresOverround(5, 1), 1.065, 0.015);
	assert.approximately(futuresOverround(20, 0), 1.12, 0.015);
	assert.approximately(futuresOverround(68, 0), 1.31, 0.015);
	assert.approximately(futuresOverround(30, 1), 1.25, 0.015);
});

test("the hold adds up to the board's total, longshots carrying the most", () => {
	const probs = board(20);
	const held = holdBoard(probs, 1.12);
	const total = [...held.values()].reduce((s, q) => s + q, 0);
	assert.approximately(total, 1.12, 1e-6);
	let lastRatio = 0;
	for (const [tid, p] of probs) {
		const ratio = held.get(tid)! / p;
		assert.isAbove(ratio, 1);
		// Each step down the board, a bigger share held.
		assert.isAtLeast(ratio, lastRatio - 1e-9);
		lastRatio = ratio;
	}
});

test("a multi-winner board holds per winner", () => {
	const one = board(16);
	const four = new Map([...one].map(([tid, p]) => [tid, Math.min(1, 4 * p)]));
	const total = [...four.values()].reduce((s, p) => s + p, 0);
	const held = holdBoard(four, 1.1);
	const heldTotal = [...held.values()].reduce((s, q) => s + q, 0);
	assert.approximately(heldTotal, 1.1 * total, 1e-6);
});

test("prices sit on the ladder and never pay more than the held chance", () => {
	const ladder = new Set(FUTURES_LADDER);
	for (let q = 0.0006; q < 0.99; q *= 1.07) {
		const a = priceHeld(q);
		assert.isTrue(ladder.has(Math.abs(a)), `${q} -> ${a}`);
		assert.isAtLeast(implied(a), q - 1e-9, `${q} -> ${a}`);
	}
	assert.strictEqual(priceHeld(0), FUTURES_TOP_PRICE);
	assert.strictEqual(priceHeld(1e-7), FUTURES_TOP_PRICE);
});

test("a board's prices are in the order of its chances", () => {
	const probs = board(30);
	const prices = priceBoard(probs, 1);
	let last = -Infinity;
	for (const [tid] of probs) {
		const a = prices.get(tid)!;
		const value = a < 0 ? -10_000 / a : a;
		assert.isAtLeast(value, last);
		last = value;
	}
	// The priced teams' prices add up to at least the hold (the ladder rounds
	// toward the book), and not far past it.
	const priced = [...probs].filter(
		([, p]) => p >= 100 / (100 + FUTURES_TOP_PRICE),
	);
	const total = priced.reduce((s, [tid]) => s + implied(prices.get(tid)!), 0);
	const target =
		futuresOverround(priced.length, 1) * priced.reduce((s, [, p]) => s + p, 0);
	assert.isAtLeast(total, target - 0.01);
	assert.isBelow(total, target + 0.04);
});

test("a team with no real chance goes up at the top rung, outside the hold", () => {
	const probs = new Map([
		[0, 0.6],
		[1, 0.3],
		[2, 0.0998],
		[3, 0.0002],
	]);
	const prices = priceBoard(probs, 0);
	assert.strictEqual(prices.get(3), FUTURES_TOP_PRICE);
	assert.isBelow(prices.get(2)!, FUTURES_TOP_PRICE);
	// A short favourite is still a favourite's price.
	assert.isBelow(prices.get(0)!, -100);
});
