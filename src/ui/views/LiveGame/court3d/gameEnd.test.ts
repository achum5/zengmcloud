import { assert, describe, test } from "vitest";
import {
	ballWayFor,
	type Ended,
	seesTo,
	wayFor,
	type BallWay,
} from "./gameEnd.ts";

const N = 4000;
const EASY: Ended = { by: 14, last: false };
const CLOSE: Ended = { by: 4, last: false };
const LAST: Ended = { by: 1, last: true };
const GOES_ON: Ended = { by: 9, last: false, series: "goesOn" };
const OVER: Ended = { by: 9, last: false, series: "over" };

const shareOf = (hit: (pid: number, seed: number) => boolean) => {
	let n = 0;
	for (let k = 0; k < N; k++) {
		n += hit(1 + (k % 97), 1000 + k * 13) ? 1 : 0;
	}
	return n / N;
};
const showing = (won: boolean, e: Ended, his = false) =>
	shareOf((pid, seed) => wayFor(pid, seed, won, e, his) !== undefined);
const ball = (way: BallWay, won: boolean, e: Ended, mobbed = false) =>
	shareOf((pid, seed) => ballWayFor(pid, seed, won, e, mobbed) === way);

describe("what a man does as a game ends", () => {
	test("the same man in the same game always the same; others not", () => {
		const all = new Set<string>();
		for (let pid = 1; pid <= 60; pid++) {
			const way = wayFor(pid, 77, false, LAST);
			assert.deepStrictEqual(way, wayFor(pid, 77, false, LAST));
			all.add(way?.anim ?? "goes");
		}
		assert.isAtLeast(all.size, 5);
	});

	test("the more there was in it, the more of them show it", () => {
		assert.isBelow(showing(true, EASY), showing(true, CLOSE));
		assert.isBelow(showing(false, EASY), showing(false, CLOSE));
		assert.isBelow(showing(false, CLOSE), showing(false, LAST));
		// (It was his to win.)
		assert.strictEqual(showing(false, LAST, true), 1);
	});

	test("the ball thrown up high is the odd game, not every one", () => {
		assert.isBelow(ball("throws", true, EASY), 0.06);
		assert.isBelow(ball("throws", true, CLOSE), 0.15);
		assert.strictEqual(ball("throws", false, EASY), 0);
		// Kept, given to an official or let go: most of them.
		for (const won of [true, false]) {
			const plain =
				ball("keeps", won, EASY) +
				ball("gives", won, EASY) +
				ball("drops", won, EASY);
			assert.isAbove(plain, 0.8);
		}
		// (His hands free for all of them coming at him.)
		assert.strictEqual(ball("keeps", true, LAST, true), 0);
	});

	test("a series that goes on, most of them straight off; over, all but a few see the other side", () => {
		const none = (won: boolean, e: Ended) =>
			shareOf((pid, seed) => seesTo(pid, seed, won, e, true).theirs === 0);
		assert.isAbove(none(true, GOES_ON), 0.7);
		assert.isAbove(none(false, GOES_ON), 0.8);
		assert.strictEqual(none(true, OVER), 0);
		assert.isBelow(none(false, OVER), 0.12);
		assert.isBelow(none(true, EASY), 0.1);
		assert.isAbove(none(false, CLOSE), none(true, CLOSE));
	});
});
