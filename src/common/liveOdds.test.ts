import { assert, describe, test } from "vitest";
import { LINES_CLOSE_S, liveGameOdds, liveSpread } from "./liveOdds.ts";
import { marginOfSpread } from "./sportsbookOdds.ts";

// The lines on a game being played (they are measured against the engine by
// worker/core/sportsbook/liveCalibration.test.ts).

const at = (
	secs: number,
	margin: number,
	points: number,
	{ spread = 0, total = 220 } = {},
) =>
	liveGameOdds({
		margin,
		secs,
		spread: marginOfSpread(spread),
		ball: 0.5,
		points,
		total,
	});

describe("live lines", () => {
	test("start where the pregame ones were", () => {
		for (const spread of [-12.5, -6, -2.5, 0, 4.5, 9, 14]) {
			const odds = at(2880, 0, 0, { spread });
			assert.strictEqual(odds.spread!.line, spread);
			assert.closeTo(odds.total!.line, 220, 1);
			assert.closeTo(odds.spread!.cover, 0.5, 0.03);
			assert.closeTo(odds.total!.over, 0.5, 0.03);
		}
	});

	test("end at the score", () => {
		const odds = at(LINES_CLOSE_S, 12, 210);
		assert.closeTo(odds.spread!.line, 12, 1);
		assert.closeTo(odds.expectedTotal, 220, 3);
		assert.isAbove(odds.win, 0.98);
		assert.strictEqual(
			liveSpread({ margin: -7, secs: 0, spread: 3, ball: 0.5 }),
			-7,
		);
	});

	test("the spread and the total come down for the finish, the moneyline stays", () => {
		const odds = at(LINES_CLOSE_S - 1, 3, 215);
		assert.isUndefined(odds.spread);
		assert.isUndefined(odds.total);
		assert.isAbove(odds.win, 0.6);
	});

	test("every line is one that can still go either way, near a coin flip", () => {
		for (let secs = LINES_CLOSE_S; secs <= 2880; secs += 120) {
			for (const margin of [0, 4, 11, 24]) {
				const points = Math.round((220 * (2880 - secs)) / 2880) + margin;
				const { spread, total } = at(secs, margin, points);
				assert.isAbove(total!.line, points);
				assert.closeTo(total!.over, 0.5, 0.12);
				assert.closeTo(spread!.cover, 0.5, 0.12);
				// (A harder line is a longer shot.)
				assert.isBelow(spread!.coverAt(spread!.line + 3), spread!.cover);
				assert.isBelow(total!.overAt(total!.line + 3), total!.over);
				assert.strictEqual(total!.overAt(total!.line), total!.over);
			}
		}
	});

	test("the two sides are each other's mirror", () => {
		const a = at(1300, 8, 118, { spread: 4.5 });
		const b = at(1300, -8, 118, { spread: -4.5 });
		assert.closeTo(a.win, 1 - b.win, 1e-9);
		assert.closeTo(a.margin, -b.margin, 0.01);
		assert.strictEqual(a.spread!.line, -b.spread!.line);
		assert.strictEqual(a.total!.line, b.total!.line);
	});
});
