import { assert, test } from "vitest";
import { CLOUD_CHANGES, unseenChanges } from "./cloudChanges.ts";
import { TRADING_CARDS_SHOWN } from "./tradingCardsShown.ts";

test("changes are numbered one after another, newest first", () => {
	CLOUD_CHANGES.forEach((c, i) => {
		assert.strictEqual(c.n, CLOUD_CHANGES.length - i);
		assert.match(c.date, /^\d{4}-\d{2}-\d{2}$/);
		assert.isAbove(c.text.length, 0);
	});
});

test("only what he hasn't seen - everything if he has seen nothing", () => {
	const shown = CLOUD_CHANGES.filter(
		(c) => !c.quiet && (!c.cards || TRADING_CARDS_SHOWN),
	);
	assert.strictEqual(unseenChanges(undefined).length, shown.length);
	assert.strictEqual(unseenChanges(CLOUD_CHANGES[0]!.n).length, 0);
	assert.deepEqual(
		unseenChanges(shown[0]!.n - 1).map((c) => c.n),
		[shown[0]!.n],
	);
});

test("one taken back out is never shown", () => {
	for (const c of CLOUD_CHANGES.filter((x) => x.quiet)) {
		assert.notInclude(
			unseenChanges(undefined).map((x) => x.n),
			c.n,
		);
		assert.notInclude(
			unseenChanges(c.n - 1).map((x) => x.n),
			c.n,
		);
	}
});

test("trading card ones are not shown while trading cards are hidden", () => {
	const cards = CLOUD_CHANGES.filter((x) => x.cards);
	assert.isAbove(cards.length, 0);
	const unseen = unseenChanges(undefined).map((x) => x.n);
	for (const c of cards) {
		if (TRADING_CARDS_SHOWN) {
			assert.include(unseen, c.n);
		} else {
			assert.notInclude(unseen, c.n);
		}
	}
});
