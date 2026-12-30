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

test("a bid is what a team can pay his team, not what he would gain it", () => {
	// Seven would gain more, with nothing the seller has a use for.
	const poor = { tid: 7, net: 0.4, pays: () => 0.06, costs: () => 0.1 };
	const real = new RealPrices(
		[{ pid: 1, own: 0.05, nets: [poor, { tid: 8, net: 0.2 }] }],
		1 / 3,
	);
	// Eight's, less Seven's.
	assert.closeTo(real.priceOf(1, [])!, 0.05 + 0.15 / 3, 1e-9);
	assert.closeTo(real.priceOf(1, [8])!, 0.05 + 0.01 / 3, 1e-9);
});

test("a team that has made its offer bids that, or nothing", () => {
	const real = new RealPrices(
		[listing(1, 0.05, { 7: 0.4, 8: 0.3, 9: 0.1 })],
		1 / 3,
	);
	assert.isTrue(real.offered(1, 7, 0.2));
	assert.closeTo(real.priceOf(1, [])!, 0.2, 0.005);
	// More than its bid is no news.
	assert.isFalse(real.offered(1, 7, 0.35));
	// Not enough for his team: it isn't a buyer.
	assert.isTrue(real.offered(1, 8, 0.04));
	assert.closeTo(real.priceOf(1, [])!, 0.1, 0.005);
	assert.isFalse(real.offered(2, 8, 0.04));
});
