import { gatherOnRun } from "./director.ts";
import { assert, describe, test } from "vitest";
import { finishFrom, finishOdds, type FinishIn } from "./finishes.ts";
import { COURT_W, dist, endX } from "./geometry.ts";
import { LAYUPS } from "./poses.ts";
import { compileStepped } from "./testGame.ts";

const oddsOf = (f: FinishIn) => Object.fromEntries(finishOdds(f));

describe("3D finishes at the rim", () => {
	test("a late pickup slows the drive into the same gather spot", () => {
		const early = gatherOnRun(740, 6, 3, 100, "dribble");
		assert.closeTo(early.at, 370, 0.001);
		for (const pickup of [555, 740, 820]) {
			const late = gatherOnRun(740, 6, 3, pickup, "dribble");
			assert.equal(late.at, pickup);
			assert.equal(late.back, early.back);
		}
	});

	test("a cutter keeps running until the pass arrives", () => {
		const early = gatherOnRun(740, 6, 3, 100);
		assert.closeTo(early.at, 370, 0.001);
		assert.equal(early.back, 3);
		const late = gatherOnRun(740, 6, 3, 555);
		assert.equal(late.at, 555);
		assert.isAbove(late.back, 0);
		assert.isBelow(late.back, 1.5);
		const end = gatherOnRun(740, 6, 3, 710);
		assert.isBelow(end.back, 0.3);
		assert.deepEqual(gatherOnRun(740, 6, 3, 740), { at: 740, back: 0 });
		assert.deepEqual(gatherOnRun(740, 6, 3, 820), { at: 740, back: 0 });
	});

	test(
		"a long offensive board gets a dribble before the putback",
		{ timeout: 60_000 },
		() => {
			// (Which boards come long differs by game: one in three to a half.)
			const putters = ["a", "b", "c"].flatMap((seed) => {
				const { tl, events } = compileStepped(seed, 50);
				return events
					.filter((e) => e.type === "fgPutBack")
					.map((e) => tl.tracks.get(e.pid as number)!);
			});
			const radius = (p: { x: number; y: number }) =>
				dist(
					{ x: Math.min(p.x, COURT_W - p.x), y: p.y },
					{ x: endX(0), y: 25 },
				);
			// (Got out past 7 ft, bounced in till his two strides have him at the
			// rim, and up with it - laid up or thrown down.)
			assert.isTrue(
				putters.some((tr) =>
					tr.acts.some((got) => {
						if (got.anim !== "snatch" && got.anim !== "board") {
							return false;
						}
						const up = tr.acts.find(
							(a) =>
								(LAYUPS.has(a.anim) || a.rim) &&
								a.t0 > got.t0 &&
								a.t0 - got.t0 < 3500,
						);
						const bounced = tr.moves.filter(
							(m) =>
								up && m.anim === "dribble" && m.t0 >= got.t0 && m.t0 < up.t0,
						);
						return (
							bounced.length > 0 &&
							radius(bounced[0]!.from) > 7 &&
							radius(bounced.at(-1)!.to) <= 9 &&
							radius(bounced.at(-1)!.to) < radius(bounced[0]!.from) - 2
						);
					}),
				),
			);
		},
	);

	test("layups come in every kind - mostly laid up, as in the NBA", () => {
		const count = new Map<string, number>();
		let all = 0;
		for (const seed of ["f1", "f2", "f3", "f4", "f5"]) {
			const { tl } = compileStepped(seed, 160);
			for (const tr of tl.tracks.values()) {
				for (const a of tr.acts) {
					if (LAYUPS.has(a.anim)) {
						count.set(a.anim, (count.get(a.anim) ?? 0) + 1);
						all += 1;
					}
				}
			}
		}
		assert.isAbove(all, 60);
		const share = (anim: string) => (count.get(anim) ?? 0) / all;
		// (NBA 2015-16: 84% laid up - off one foot or two - 8% finger rolls,
		// 9% reverses.)
		assert.isAbove(share("layup"), 0.45);
		for (const anim of LAYUPS) {
			assert.isAtMost(share(anim), share("layup"), anim);
		}
		assert.isAbove(share("fingerRoll"), 0.02);
		assert.isAtMost(share("scoop"), 0.08);
	}, 120_000);

	test("how he comes in picks the finish: fast for a finger roll, the baseline for a reverse, a stop for a power layup", () => {
		const base: FinishIn = { pace: 9, from: 20, stopped: false };
		const fast = oddsOf({ ...base, pace: 15 });
		const slow = oddsOf({ ...base, pace: 4 });
		assert.isAbove(fast.fingerRoll!, slow.fingerRoll!);
		const baseline = oddsOf({ ...base, from: 90 });
		const straight = oddsOf({ ...base, from: 0 });
		assert.isAbove(baseline.reverseLayup!, 4 * straight.reverseLayup!);
		const stopped = oddsOf({ ...base, pace: 1, stopped: true });
		const moving = oddsOf(base);
		assert.isAbove(stopped.powerLayup!, 0.4);
		assert.isBelow(moving.powerLayup!, 0.1);
		// (Coming in where there is no room to go under: no reverse.)
		assert.strictEqual(
			Object.fromEntries(finishOdds({ ...base, from: 90 }, false)).reverseLayup,
			0,
		);
	});

	test("where he picks it up from is measured round from straight on", () => {
		const rim = { x: 88.75, y: 25 };
		assert.closeTo(finishFrom({ x: 70, y: 25 }, rim), 0, 1e-9);
		assert.closeTo(finishFrom({ x: 88.75, y: 10 }, rim), 90, 1e-9);
		assert.closeTo(
			finishFrom({ x: 5.25 + 10, y: 35 }, { x: 5.25, y: 25 }),
			45,
			1e-9,
		);
	});
});
