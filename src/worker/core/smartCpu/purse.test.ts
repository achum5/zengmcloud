import { assert, test } from "vitest";
import { Purse } from "./purse.ts";

test("a buyer pays first with what is worth most to the seller for what it costs", () => {
	// A bench player who does nothing for the seller, a first that does as much
	// for each, and a prospect the buyer has no use for.
	const purse = new Purse([
		{ cost: 0.05, worth: 0.01 },
		{ cost: 0.04, worth: 0.04 },
		{ cost: 0.01, worth: 0.03 },
	]);
	assert.closeTo(purse.pays(0.01), 0.03, 1e-9);
	assert.closeTo(purse.pays(0.03), 0.05, 1e-9);
	assert.closeTo(purse.pays(0.05), 0.07, 1e-9);
	assert.closeTo(purse.costs(0.03), 0.01, 1e-9);
	assert.closeTo(purse.costs(0.05), 0.03, 1e-9);
});

test("a team can pay no more than it has, however much it would gain", () => {
	const purse = new Purse([{ cost: 0.04, worth: 0.02 }]);
	assert.closeTo(purse.pays(1), 0.02, 1e-9);
	assert.strictEqual(purse.costs(0.03), Number.POSITIVE_INFINITY);
	assert.strictEqual(new Purse([]).pays(1), 0);
	assert.strictEqual(new Purse([]).costs(0.001), Number.POSITIVE_INFINITY);
	assert.strictEqual(purse.pays(-0.01), Number.NEGATIVE_INFINITY);
});

test("what costs the buyer nothing is given before anything else", () => {
	const purse = new Purse([
		{ cost: -0.01, worth: 0.02 },
		{ cost: 0.04, worth: 0.02 },
		// Nothing the seller would want.
		{ cost: -0.03, worth: -0.05 },
	]);
	assert.closeTo(purse.pays(0), 0.02, 1e-9);
	assert.strictEqual(purse.costs(0.02), 0);
	assert.closeTo(purse.costs(0.03), 0.02, 1e-9);
});
