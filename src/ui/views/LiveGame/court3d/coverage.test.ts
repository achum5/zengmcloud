import { assert, describe, test } from "vitest";
import { coverDead, joinedUp, skippedIn, without } from "./coverage.ts";
import { tightAt } from "./coverage.ts";
import { fastAt } from "./pictureSpeed.ts";
import { shownAt } from "./evaluate.ts";
import { makeFollow } from "./follow.ts";
import { makePlayClock, stepShow, type Show } from "./show.ts";
import { compile } from "./testGame.ts";
import type { Beat } from "./timeline.ts";

const beat = (i: number, type: string, at: number, end = at + 500): Beat => ({
	i,
	type,
	preStart: at - 500,
	actionStart: at,
	end,
});
const him = () => ({ pids: [7], ms: 2000 });

describe("a dead ball", () => {
	test("in tight on a man, then cut past to just before play goes on", () => {
		const { skips, tights } = coverDead(
			[[1000, 9000]],
			[beat(0, "tov", 500), beat(1, "fga", 12_000)],
			[],
			him,
		);
		assert.deepEqual(tights, [{ t0: 1000, t1: 3000, pids: [7] }]);
		assert.strictEqual(skips.length, 1);
		assert.strictEqual(skips[0]![0], 3000);
		assert.isBelow(skips[0]![1], 9000);
		assert.isAbove(skips[0]![1], 8000);
	});

	test("a short one is played as it is; one a little longer, on him all through", () => {
		assert.deepEqual(coverDead([[1000, 2500]], [], [], him), {
			skips: [],
			tights: [],
		});
		const { skips, tights } = coverDead([[1000, 4200]], [], [], him);
		assert.deepEqual(skips, []);
		assert.strictEqual(tights.length, 1);
		assert.isAbove(tights[0]!.t1, 3000);
	});

	test("over a break: from him straight to the huddle, and from the huddle straight to the next", () => {
		const outs: boolean[] = [];
		const { skips, tights } = coverDead(
			[
				[1000, 8000],
				[12_300, 20_000],
			],
			[beat(0, "timeout", 200, 12_000), beat(1, "fga", 26_000)],
			[{ t0: 8000, t1: 12_000 }],
			(_, out) => {
				outs.push(out);
				return him();
			},
		);
		assert.deepEqual(outs, [false, true]);
		assert.deepEqual(skips[0], [3000, 8000]);
		assert.strictEqual(tights[1]!.t0, 12_000);
	});

	test("two with nothing between them are one; with a play between them, two", () => {
		const dead: [number, number][] = [
			[1000, 5000],
			[6000, 12_000],
		];
		assert.strictEqual(
			coverDead(dead, [beat(0, "sub", 5500)], [], him).tights.length,
			1,
		);
		assert.strictEqual(
			coverDead(dead, [beat(0, "ft", 5500)], [], him).tights.length,
			2,
		);
	});

	test("stretches less others, and put together", () => {
		assert.deepEqual(without([[0, 10]], [[3, 5]]), [
			[0, 3],
			[5, 10],
		]);
		assert.deepEqual(without([[0, 10]], [[3, 9]], 2), [[0, 3]]);
		assert.deepEqual(
			joinedUp([
				[5, 8],
				[0, 5],
			]),
			[[0, 8]],
		);
		assert.isTrue(skippedIn([[3, 9]], 3, 9));
		assert.isFalse(skippedIn([[3, 9]], 3, 6));
	});
});

describe("cut past", () => {
	// Two lines go up while what is cut past goes by: the picture stands on the
	// near side of it till they have, and then is on the far side at once.
	test("no time in the show, and never a frame of it", () => {
		const tl = {
			beats: [
				beat(0, "tov", 1000),
				beat(1, "sub", 3500),
				beat(2, "sub", 4500),
				beat(3, "fga", 9000),
			],
			end: 10_000,
		};
		const show: Show = {
			fastAt: () => 1,
			cuts: [],
			replays: [],
			replaySpeed: 0.4,
			gaps: [[3000, 7000]],
		};
		const s = makePlayClock(false, 0);
		let cursor = 0;
		const p = {
			paused: false,
			rate: 1,
			follower: false,
			along: false,
			keyPlan: undefined,
			eventsLength: 4,
			onReady: () => {
				cursor += 1;
			},
		};
		const f = makeFollow();
		for (let now = 0; now < 20_000 && s.t < 9500; now += 16) {
			stepShow(s, { ...p, cursor }, f, tl, show, undefined, now, now);
			assert.isFalse(s.t > 3000 && s.t < 7000, `at ${s.t}`);
		}
		assert.isAtLeast(s.t, 9000);
		// (All of it but what is cut past, and no more.)
		assert.approximately(s.w, s.t - 4000, 1);
	});
});

describe("a game's dead balls", () => {
	const { tl } = compile("covered", 60);
	const { skips = [], tights = [] } = tl;

	test("never run through fast: what is not shown is cut past", () => {
		assert.isAbove(tights.length, 8);
		assert.isAbove(skips.length, 6);
		for (const x of tights) {
			for (let t = x.t0; t < x.t1; t += 50) {
				assert.strictEqual(fastAt(tl, t), 1, `at ${t}`);
			}
		}
	});

	test("on men out there, for as long as a broadcast is", () => {
		for (const x of tights) {
			assert.isAtLeast(x.t1 - x.t0, 1000);
			assert.isAtMost(x.t1 - x.t0, 5000);
			for (const pid of x.pids) {
				assert.isTrue(shownAt(tl, pid, x.t0), `${pid} at ${x.t0}`);
			}
		}
	});

	test("cut past only from a look at somebody, or a break's picture", () => {
		for (const [a] of skips) {
			assert.isTrue(
				tightAt(tights, a - 1) !== undefined ||
					tl.shots.some((x) => Math.abs(x.t1 - a) < 1000),
				`at ${a}`,
			);
		}
	});

	test("no play happens in what is cut past", () => {
		for (const [a, b] of skips) {
			for (const x of tl.beats) {
				if (/^(fg|tp|miss|blk|orb|drb|ft|tov|stl|pf)/.test(x.type)) {
					assert.isFalse(
						x.actionStart > a + 1 && x.actionStart < b,
						`${x.type} at ${x.actionStart}`,
					);
				}
			}
		}
	});
});
