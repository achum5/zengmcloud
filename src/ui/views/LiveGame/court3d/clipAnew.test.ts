import { assert, describe, test } from "vitest";
import { clipLines, cutReel, isMade } from "../../../../common/recapReel.ts";
import { withShotsAt } from "../../../../common/shotSpots.ts";
import { benchDoing } from "./benchLife.ts";
import { compileStaged } from "./director.ts";
import { benchMoodAt, crowdLagAt } from "./scene.ts";
import { flightAt, levelAt, runAt } from "./sound/crowd.ts";
import { SoundScorer } from "./sound/score.ts";
import { fakeGame, gidOf } from "./testGame.ts";

const NIGHT = { playoffs: false, full: 1 };

const reelOf = (seed: string) => {
	const { events, players } = fakeGame(seed, 120);
	const lines = withShotsAt(events);
	const keep = new Set<number>();
	const made: number[] = [];
	for (const [i, e] of lines.entries()) {
		if (["period", "overtime", "gameOver"].includes(e.type)) {
			keep.add(i);
		} else if (isMade(e.type)) {
			made.push(i);
		}
	}
	for (let k = 3; k < made.length; k += 6) {
		for (const i of clipLines(lines, made[k]!)) {
			keep.add(i);
		}
	}
	const tl = compileStaged({
		events: cutReel(lines, keep).events,
		players,
		gid: gidOf(seed),
		step: true,
		possession: true,
		floor: false,
		learned: false,
	});
	return { tl, players };
};

describe("a reel's clip begins with nothing left of the one before", () => {
	for (const seed of ["a", "b"]) {
		const { tl, players } = reelOf(seed);
		const clips = tl.clips!.filter((c) => c > 0);
		// (Till something happens in it.)
		const quiet = (c: number) => tl.fx.find((f) => f.t >= c)?.t ?? tl.end;

		test(`${seed}: some of them end with the building up`, () => {
			assert.isAbove(clips.length, 4);
			assert.isTrue(
				clips.some((c) =>
					crowdLagAt(tl, c - 1, 0).some((v, i) => i % 4 === 0 && v > 0.8),
				),
			);
		});

		test(`${seed}: the fans sat, however slow`, () => {
			for (const c of clips) {
				for (let t = c; t < Math.min(c + 1500, quiet(c)); t += 50) {
					const lag = crowdLagAt(tl, t, 0);
					for (let i = 0; i < lag.length; i += 4) {
						assert.strictEqual(lag[i], 0, `up, ${t - c} ms into ${c}`);
						assert.notStrictEqual(lag[i + 2], 1, "a hand for the last one");
					}
				}
			}
		});

		test(`${seed}: the building's sound its own`, () => {
			for (const c of clips) {
				assert.strictEqual(runAt(tl, c), 0);
				assert.isUndefined(flightAt(tl, c));
				assert.isBelow(levelAt(tl, c, NIGHT), 0.4);
			}
		});

		test(`${seed}: no roar rings on past its clip`, () => {
			const film = new SoundScorer(NIGHT).film(tl, 0, tl.end, undefined);
			let n = 0;
			for (const h of film.heard) {
				const till = clips.find((c) => c > h.after * 1000);
				if ((h.slot === "cheer" || h.slot === "roar") && till !== undefined) {
					n++;
					assert.isAbove(h.lasts, 0);
					assert.isAtMost(h.after + h.lasts, till / 1000 + 0.001);
				}
			}
			assert.isAbove(n, 2);
		});

		test(`${seed}: the benches and the men over it`, () => {
			for (const c of clips) {
				for (const team of [0, 1] as const) {
					assert.isUndefined(benchMoodAt(tl, c, team).from);
					for (const [k, p] of players.entries()) {
						const d = benchDoing(tl, p.pid, team, k, c, () => undefined);
						assert.isUndefined(d);
					}
				}
				for (const tr of tl.tracks.values()) {
					for (const f of tr.felt ?? []) {
						assert.isFalse(f.t0 < c && f.t1 > c, `${tr.pid} at ${c}`);
					}
					for (const g of tr.arms) {
						assert.isFalse(g.t0 < c - 1 && g.t1 > c + 1, `${g.kind} at ${c}`);
					}
				}
			}
		});
	}
});
