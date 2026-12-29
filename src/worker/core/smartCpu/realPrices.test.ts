import { assert, test } from "vitest";
import { RealPrices, settle, type Listing } from "./realPrices.ts";

const listing = (
	pid: number,
	own: number,
	nets: Record<number, number>,
): Listing => ({
	pid,
	own,
	nets: Object.entries(nets).map(([tid, net]) => ({ tid: Number(tid), net })),
});

test("a player nobody else would pay for has no price past his use", () => {
	const real = new RealPrices(
		[listing(1, 0.05, {}), listing(2, 0.05, { 7: 0.04 })],
		1 / 3,
	);
	assert.strictEqual(real.priceOf(1, []), Number.NEGATIVE_INFINITY);
	assert.strictEqual(real.priceOf(2, []), Number.NEGATIVE_INFINITY);
	assert.isUndefined(real.priceOf(3, []));
});

test("two favorites who would like five players set the price of the two they would buy", () => {
	const listings = [
		listing(1, 0.05, { 7: 0.4, 8: 0.38 }),
		listing(2, 0.05, { 7: 0.36, 8: 0.34 }),
		listing(3, 0.05, { 7: 0.2, 8: 0.2 }),
		listing(4, 0.05, { 7: 0.2, 8: 0.2 }),
		listing(5, 0.05, { 7: 0.2, 8: 0.2 }),
	];
	const prices = settle(listings);
	// One each, so the best costs what he is better than the next by.
	assert.closeTo(prices.get(1)! - prices.get(2)!, 0.04, 0.005);
	assert.isBelow(prices.get(2)!, 0.06);
	for (const pid of [3, 4, 5]) {
		assert.strictEqual(prices.get(pid), 0.05);
	}
});

test("two teams after the one player bid him up to what the second would pay", () => {
	const listings = [listing(1, 0.05, { 7: 0.4, 8: 0.3, 9: 0.1 })];
	assert.closeTo(settle(listings).get(1)!, 0.3, 0.005);
	const real = new RealPrices(listings, 1 / 3);
	assert.closeTo(real.priceOf(1, [])!, 0.3, 0.005);
	// Without the keenest, what the next two would pay - and no less than the
	// seller's share of what a sale to the one left makes.
	assert.closeTo(real.priceOf(1, [7])!, 0.05 + 0.25 / 3, 1e-9);
	assert.closeTo(real.priceOf(1, [7, 8])!, 0.05 + 0.05 / 3, 1e-9);
	assert.strictEqual(real.priceOf(1, [7, 8, 9]), Number.NEGATIVE_INFINITY);
});
