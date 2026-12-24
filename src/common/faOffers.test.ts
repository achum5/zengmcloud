import { assert, test } from "vitest";
import {
	faPoints,
	faWeight,
	isOffer,
	offerAmount,
	offersFor,
} from "./faOffers.ts";

const price = {
	normal: 10_000,
	ask: 10_000,
	minContract: 1000,
	maxContract: 50_000,
};

test("four teams' odds for one player", () => {
	// Mood 5, mood 0 paying 20% more, mood 0, mood -4 asked for 20% more.
	const weights = [
		faPoints(5, 10_000, 10_000),
		faPoints(0, 10_000, 12_000),
		faPoints(0, 10_000, 10_000),
		faPoints(-4, 10_000, 12_000),
	].map(faWeight);
	const all = weights.reduce((sum, weight) => sum + weight, 0);
	assert.deepEqual(
		weights.map((weight) => Math.round((weight / all) * 100)),
		[43, 35, 11, 11],
	);
});

test("an offer is never below what he asks for, nor above the max contract", () => {
	assert.equal(offerAmount(price), 10_000);
	assert.equal(offerAmount(price, 20), 12_000);
	assert.equal(offerAmount({ ...price, ask: 13_000 }, 20), 13_000);
	assert.equal(offerAmount({ ...price, normal: 45_000 }, 50), 50_000);
	assert.deepEqual(
		offersFor({ ...price, ask: 13_000 }).map(({ over }) => over),
		[35, 40, 45, 50],
	);
	// (At the max already, there is nothing to add.)
	assert.deepEqual(offersFor({ ...price, normal: 50_000, ask: 50_000 }), []);
});

test("offers go up to half again, in steps", () => {
	for (const good of [5, 10, 50]) {
		assert(isOffer(good));
	}
	for (const bad of [0, 3, 55, -5, 1.5, "5", null, undefined, Infinity]) {
		assert(!isOffer(bad));
	}
});
