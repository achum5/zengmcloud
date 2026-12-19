import { afterEach, assert, describe, test } from "vitest";
import { askSent, asksNow, pendingAsksTest } from "./pendingAsks.ts";

describe("what the page waited on the league's worker for", () => {
	afterEach(() => {
		pendingAsksTest.reset();
	});

	test("nothing asked yet", () => {
		assert.strictEqual(
			asksNow(),
			"nothing unanswered, never answered, 0 asked in all",
		);
	});

	test("the oldest unanswered named, and the last answer's time", () => {
		const t0 = performance.now();
		const first = askSent("main.first");
		askSent("main.second");
		const third = askSent("main.third");
		first();
		third();
		// (Answered twice - once, fails: no matter.)
		third();
		const line = asksNow(t0 + 12_000);
		assert.match(
			line,
			/^1 ask unanswered \(oldest main\.second, 1\d\.\d s\), last answer 1\d\.\d s before, 3 asked in all$/,
		);
	});
});
