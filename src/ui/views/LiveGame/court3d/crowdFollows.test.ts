import { assert, test } from "vitest";
import { onFeetAt, tensionAt } from "./evaluate.ts";
import {
	boardAt,
	crowdAt,
	crowdUp,
	shotRiseAt,
	timeoutRoarAt,
} from "./scene.ts";
import { crowdOf, runAt } from "./sound/crowd.ts";
import { compile } from "./testGame.ts";

// THE CROWD FOLLOWS THE GAME, the way the footage has it: a run's baskets
// each a bigger pop, the seats up as a home three goes in a run, the
// building roaring into a timeout called against a run, on its feet for the
// last possessions of a close one (not all of crunch time), still and
// stunned by a road basket then, and its boards putting a home win up in
// lights.

// (Games whose 4th quarter and overtimes are their last four minutes, played
// to the horn: finishes with a last minute in them - see fakeGame.)
const SEEDS = ["a", "b", "c", "d"];
const LATE = 240;
const made = new Map<string, ReturnType<typeof compile>>();
const game = (seed: string) => {
	let g = made.get(seed);
	if (!g) {
		g = compile(seed, 140, LATE);
		made.set(seed, g);
	}
	return g;
};

test("a run: each home basket a bigger pop, sat back down between them", () => {
	let deep = 0;
	let first = 0;
	for (const seed of SEEDS) {
		const { tl } = game(seed);
		for (const c of tl.fx) {
			if (c.kind !== "cheer" || c.team !== 1) {
				continue;
			}
			// (Not the final horn's, nor another big play on top of it.)
			if (
				tl.fx.some(
					(f) =>
						(f.kind === "roar" || f.kind === "block") &&
						f.team === 1 &&
						Math.abs(f.t - c.t) < 5000,
				) ||
				tl.beats.some((b) => b.type === "gameOver" && b.actionStart <= c.t)
			) {
				continue;
			}
			const n = runAt(tl, c.t + 1);
			const at = `${seed} @${Math.round(c.t)} run ${n}`;
			if (n >= 3) {
				deep += 1;
				assert.isAtLeast(crowdUp(tl, c.t + 800), 0.35, at);
			} else if (n === 1) {
				first += 1;
				assert.strictEqual(crowdUp(tl, c.t + 800), 0, at);
			}
			// Sat back down a few seconds after.
			assert.strictEqual(crowdUp(tl, c.t + 4500), 0, at);
		}
	}
	assert.isAtLeast(deep, 2);
	assert.isAtLeast(first, 10);
}, 240_000);

test("a big home basket deep in a run keeps the building up longer", () => {
	let long = 0;
	let short = 0;
	for (const seed of SEEDS) {
		const { tl } = game(seed);
		for (const r of tl.fx) {
			if (r.kind !== "roar" || r.team !== 1 || !r.what) {
				continue;
			}
			if (
				tl.fx.some(
					(f) =>
						f !== r &&
						(f.kind === "roar" || f.kind === "block") &&
						f.t > r.t &&
						f.t - r.t < 4000,
				)
			) {
				continue;
			}
			const n = runAt(tl, r.t);
			const up = crowdUp(tl, r.t + 2500);
			if (n >= 3) {
				long += 1;
				assert.strictEqual(up, 1, `${seed} @${Math.round(r.t)}`);
			} else if (n === 1) {
				short += 1;
				assert.isBelow(up, 0.5, `${seed} @${Math.round(r.t)}`);
			}
		}
	}
	assert.isAtLeast(long, 1);
	assert.isAtLeast(short, 3);
}, 240_000);

test("up with a home three in a run, the same made or missed till it is decided", () => {
	const seen = { made: 0, missed: 0, road: 0, two: 0 };
	for (const seed of SEEDS) {
		const { tl } = game(seed);
		for (const f of crowdOf(tl).flights) {
			const at = `${seed} @${Math.round(f.t0)}`;
			const late = onFeetAt(tl, f.t0) >= 1 || tensionAt(tl, f.t0) >= 1;
			if (f.team !== 1) {
				seen.road += 1;
				assert.strictEqual(shotRiseAt(tl, (f.t0 + f.t1) / 2), 0, at);
				continue;
			}
			if (late) {
				continue;
			}
			if (!f.three) {
				seen.two += 1;
				assert.strictEqual(shotRiseAt(tl, (f.t0 + f.t1) / 2), 0, at);
				continue;
			}
			if (runAt(tl, f.t0) < 2 || f.t1 - f.t0 < 800) {
				continue;
			}
			// Not yet, a beat after he lets it go, then up as it flies.
			assert.strictEqual(shotRiseAt(tl, f.t0 + 200), 0, at);
			const flying = shotRiseAt(tl, f.t0 + 750);
			assert.closeTo(flying, 0.6, 1e-9, at);
			assert.isAtLeast(crowdAt(tl, f.t0 + 750, 0).up, 0.6, at);
			assert.closeTo(shotRiseAt(tl, f.t1), 0.6, 1e-9, at);
			// And then a make is the building's roar; a miss sits it down.
			assert.strictEqual(shotRiseAt(tl, f.t1 + 1100), 0, at);
			if (f.made) {
				seen.made += 1;
				assert.isAtLeast(crowdAt(tl, f.t1 + 1100, 0).up, 0.9, at);
			} else {
				seen.missed += 1;
			}
		}
	}
	assert.isAtLeast(seen.made + seen.missed, 2, JSON.stringify(seen));
	assert.isAtLeast(seen.road, 50);
	assert.isAtLeast(seen.two, 50);
}, 240_000);

test("a timeout into a run: up and roaring into it, then sat for it", () => {
	let roared = 0;
	let not = 0;
	for (const seed of SEEDS) {
		const { tl } = game(seed);
		for (const b of tl.beats) {
			if (b.type !== "timeout") {
				continue;
			}
			const at = `${seed} @${Math.round(b.actionStart)}`;
			if (runAt(tl, b.actionStart) >= 3) {
				roared += 1;
				assert.strictEqual(timeoutRoarAt(tl, b.actionStart + 2000), 1, at);
				assert.strictEqual(crowdAt(tl, b.actionStart + 2000, 0).up, 1, at);
				assert.strictEqual(boardAt(tl, b.actionStart + 2000), "noise", at);
				if (b.end > b.actionStart + 7100) {
					assert.strictEqual(timeoutRoarAt(tl, b.actionStart + 7100), 0, at);
				}
			} else {
				not += 1;
				assert.strictEqual(timeoutRoarAt(tl, b.actionStart + 2000), 0, at);
			}
		}
	}
	assert.isAtLeast(roared, 1);
	assert.isAtLeast(not, 3);
}, 240_000);

test("on its feet for the last possessions of a close one - not all of crunch time", () => {
	let feet = 0;
	let stood = 0;
	let sat = 0;
	for (const seed of SEEDS) {
		const { tl } = game(seed);
		for (const [t, level] of tl.feet ?? []) {
			if (level < 1) {
				continue;
			}
			feet += 1;
			// (Only ever late in a close one - and up, stood there, its arms
			// going now and then.)
			assert.strictEqual(tensionAt(tl, t + 1), 1, seed);
			assert.isAtLeast(crowdAt(tl, t + 50, 0).up, 0.9, seed);
			// (A moment in it with nothing else going on.)
			const end = tl.feet!.find(([u]) => u > t)?.[0] ?? tl.end;
			for (let u = t + 50; u < end; u += 500) {
				if (
					crowdUp(tl, u) > 0 ||
					shotRiseAt(tl, u) > 0 ||
					timeoutRoarAt(tl, u) > 0 ||
					tl.fx.some((f) => f.t <= u && u - f.t < 6000 && f.kind === "cheer") ||
					tl.beats.some((b) => b.type === "gameOver" && b.actionStart <= u)
				) {
					continue;
				}
				const arms = [0, 400, 800, 1200, 1600, 2000, 2400, 2800].map((now) =>
					crowdAt(tl, u, now),
				);
				assert.isTrue(
					arms.some((x) => x.still),
					`${seed} @${u}`,
				);
				assert.isTrue(
					arms.some((x) => x.wave),
					`${seed} @${u}`,
				);
				stood += 1;
				break;
			}
		}
		// Crunch time before then: sat through the play, when nothing is
		// going on.
		for (let t = 0; t < tl.end; t += 1000) {
			if (tensionAt(tl, t) < 1 || onFeetAt(tl, t) >= 1) {
				continue;
			}
			const quiet =
				!tl.fx.some((f) => f.t <= t && t - f.t < 6000 && f.team === 1) &&
				shotRiseAt(tl, t) === 0 &&
				timeoutRoarAt(tl, t) === 0 &&
				!tl.shots.some((s) => t >= s.t0 && t <= s.t1) &&
				!tl.beats.some((b) => b.type === "gameOver" && b.actionStart <= t);
			if (quiet) {
				sat += 1;
				assert.strictEqual(crowdAt(tl, t, 0).up, 0, `${seed} @${t}`);
			}
		}
		// A game staged before there was any of this: on its feet all
		// through crunch time, as it was.
		const old = { ...tl, feet: undefined };
		for (const [t, level] of tl.tension) {
			if (level >= 1) {
				assert.strictEqual(onFeetAt(old, t + 1), 1, seed);
			}
		}
	}
	assert.isAtLeast(feet, 1);
	assert.isAtLeast(stood, 1);
	assert.isAtLeast(sat, 5);
}, 240_000);

test("a road basket at the death: the building stays up, still", () => {
	let stunned = 0;
	for (const seed of SEEDS) {
		const { tl } = game(seed);
		for (const c of tl.fx) {
			if (c.kind !== "cheer" || c.team !== 0 || onFeetAt(tl, c.t) < 1) {
				continue;
			}
			if (tl.beats.some((b) => b.type === "gameOver" && b.actionStart <= c.t)) {
				continue;
			}
			if (
				tl.fx.some(
					(f) =>
						f.team === 1 &&
						f.t > c.t &&
						f.t < c.t + 2600 &&
						f.kind !== "whistle",
				)
			) {
				continue;
			}
			stunned += 1;
			for (const now of [0, 130, 260, 390, 520, 650, 780, 910]) {
				const x = crowdAt(tl, c.t + 2000, now);
				const at = `${seed} @${Math.round(c.t)}`;
				assert.isAtLeast(x.up, 0.9, at);
				assert.isFalse(x.wave, at);
				assert.isTrue(x.still, at);
				assert.isUndefined(x.clap, at);
			}
		}
	}
	assert.isAtLeast(stunned, 1);
}, 240_000);

test("the boards put a home win up in lights", () => {
	const seen = new Set<number>();
	for (const seed of SEEDS) {
		const { tl } = game(seed);
		const over = tl.beats.find((b) => b.type === "gameOver")!;
		const cheer = tl.fx.find(
			(f) => f.kind === "cheer" && f.t >= over.actionStart - 1,
		)!;
		seen.add(cheer.team!);
		assert.strictEqual(
			boardAt(tl, over.actionStart + 2000),
			cheer.team === 1 ? "win" : "name",
			seed,
		);
	}
	assert.strictEqual(seen.size, 2);
}, 240_000);
