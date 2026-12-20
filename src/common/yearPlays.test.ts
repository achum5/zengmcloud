import { assert, describe, test } from "vitest";
import type { RecapPlay } from "./recapReel.ts";
import {
	CLINCH_PLAYS,
	clinchPlays,
	PLAYOFF_STAKES,
	rankYearPlays,
	YEAR_PLAYS,
	YEAR_PLAYS_EACH,
	YEAR_PLAYS_KIND,
	type YearCandidate,
} from "./yearPlays.ts";

const play = (i: number, pid: number, w: number, more = {}): RecapPlay => ({
	i,
	from: i,
	to: i + 1,
	w,
	kind: "dunk",
	pid,
	t: 0,
	period: 4,
	clock: 30,
	...more,
});

const cand = (gid: number, p: RecapPlay, playoffs = false): YearCandidate => ({
	gid,
	play: p,
	playoffs,
});

describe("plays of the year", () => {
	test("the biggest first, no man more than his share", () => {
		const candidates: YearCandidate[] = [];
		// One man with the twenty biggest plays, others with smaller ones.
		for (let k = 0; k < 20; k++) {
			candidates.push(cand(1, play(k, 7, 100 - k)));
		}
		const kinds = ["dunk", "three", "block", "steal", "rim"] as const;
		for (let k = 0; k < 20; k++) {
			candidates.push(
				cand(2, play(k, 10 + k, 50 - k, { kind: kinds[k % kinds.length] })),
			);
		}
		const ranked = rankYearPlays(candidates);
		assert.strictEqual(ranked.length, YEAR_PLAYS);
		assert.strictEqual(
			ranked.filter((c) => c.play.pid === 7).length,
			YEAR_PLAYS_EACH,
		);
		assert.deepEqual(
			ranked.slice(0, 2).map((c) => c.play.w),
			[100, 99],
		);
		for (let k = 1; k < ranked.length; k++) {
			assert.isAtLeast(ranked[k - 1]!.play.w, ranked[k]!.play.w);
		}
	});

	test("no more of one kind than its share", () => {
		const candidates: YearCandidate[] = [];
		for (let k = 0; k < 20; k++) {
			candidates.push(cand(1, play(k, k, 100 - k, { kind: "three" })));
		}
		candidates.push(cand(1, play(50, 99, 1, { kind: "block" })));
		const ranked = rankYearPlays(candidates);
		assert.strictEqual(
			ranked.filter((c) => c.play.kind === "three").length,
			YEAR_PLAYS_KIND,
		);
		assert.isTrue(ranked.some((c) => c.play.kind === "block"));
	});

	test("a playoff play outweighs the same play in the regular season", () => {
		const ranked = rankYearPlays([
			cand(1, play(0, 1, 10)),
			cand(2, play(0, 2, 10 / PLAYOFF_STAKES + 0.1), true),
		]);
		assert.strictEqual(ranked[0]!.gid, 2);
	});

	test("garbage time is left out, but a winner never is", () => {
		const ranked = rankYearPlays([
			cand(1, play(0, 1, 50, { garbage: true })),
			cand(1, play(1, 2, 40, { garbage: true, winner: "won" })),
		]);
		assert.deepEqual(
			ranked.map((c) => c.play.pid),
			[2],
		);
	});

	test("the title game's best, in the order they happened", () => {
		const candidates = [
			cand(5, play(30, 1, 5), true),
			cand(5, play(10, 2, 9), true),
			cand(5, play(20, 3, 7), true),
			cand(5, play(40, 4, 1), true),
			cand(4, play(0, 5, 99), true),
		];
		const out = clinchPlays(candidates, 5);
		assert.strictEqual(out.length, CLINCH_PLAYS);
		assert.deepEqual(
			out.map((c) => c.play.i),
			[10, 20, 30],
		);
		assert.deepEqual(clinchPlays(candidates, undefined), []);
	});
});
