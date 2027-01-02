import { assert, describe, test } from "vitest";
import type { RawEvent } from "./director.ts";
import { evalPlayer, poseOf } from "./evaluate.ts";
import { makeFeelings } from "./feltNow.ts";
import { makeHearts, showing, type Way, WAYS, type What } from "./outburst.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { compileStepped } from "./testGame.ts";

const line = (type: string, clock: number, more: object = {}): RawEvent =>
	({ type, clock, ...more }) as RawEvent;
const sideOf = (pid: number) => (pid < 10 ? 1 : 0) as 0 | 1;
const EVEN = {
	hot: () => 0.6,
	sour: () => 0.6,
	fouls: () => 0,
	crunch: () => 0,
};
// (How many of so many men, so many times each, it comes out of with their
// arms.)
const rate = (what: What, hearts = EVEN, more = 0) => {
	let n = 0;
	for (let pid = 0; pid < 200; pid++) {
		for (let k = 0; k < 40; k++) {
			n += showing(what, pid, k, hearts, more).way ? 1 : 0;
		}
	}
	return n / 8000;
};

describe("3D: what a man shows of what has just happened to him", () => {
	test("no more often than on film: most baskets and most whistles, nothing with his arms", () => {
		assert.isBelow(rate("made"), 0.12);
		assert.isBelow(rate("three"), 0.4);
		assert.isBelow(rate("called"), 0.32);
		assert.isBelow(rate("missed"), 0.06);
		// (An offensive foul: most of them have something to say.)
		assert.isAbove(rate("offensive"), 0.45);
	});

	test("what has built up in him comes out: a sour man, a hot one, the last minutes", () => {
		assert.isAbove(
			rate("called", { ...EVEN, sour: () => 3 }),
			2 * rate("called"),
		);
		assert.isAbove(
			rate("three", { ...EVEN, hot: () => 3 }),
			1.4 * rate("three"),
		);
		assert.isAbove(
			rate("made", { ...EVEN, crunch: () => 1 }),
			2 * rate("made"),
		);
	});

	test("a man's third basket in a row: out of him well more often than his first", () => {
		const hot = (makes: number) => {
			const hearts = makeHearts(
				Array.from({ length: makes }, (_, k) =>
					line("fgMidRange", 700 - 45 * k, { pid: 1 }),
				),
				sideOf,
			);
			hearts.to(makes);
			return { ...EVEN, hot: () => hearts.hot(1) };
		};
		for (const what of ["made", "three"] as const) {
			assert.isAbove(rate(what, hot(3)), 1.4 * rate(what, hot(1)), what);
		}
	});

	test("each man his own way of it, and as much of it as he is like", () => {
		const own = new Set<string>();
		const often: number[] = [];
		for (let pid = 0; pid < 60; pid++) {
			const ways = new Map<string, number>();
			let n = 0;
			for (let k = 0; k < 400; k++) {
				const { way } = showing("called", pid, k, EVEN);
				if (way) {
					n += 1;
					ways.set(way, (ways.get(way) ?? 0) + 1);
				}
			}
			often.push(n / 400);
			if (n > 20) {
				const [first, k] = [...ways].sort((a, b) => b[1] - a[1])[0]!;
				own.add(first);
				// (His own way, most of what he does.)
				assert.isAbove(k / n, 0.2, `${pid}`);
			}
		}
		assert.isAbove(own.size, 3);
		assert.isBelow(Math.min(...often), 0.1);
		assert.isAbove(Math.max(...often), 0.3);
	});

	test("it builds up and wears off with the game: every basket counted, a run, a grievance", () => {
		const hearts = makeHearts(
			[
				line("fgPutBack", 700, { pid: 1 }),
				line("fgTipIn", 690, { pid: 1 }),
				line("tp", 680, { pid: 1 }),
				line("pfNonShooting", 670, { pid: 11 }),
				line("missAtRim", 660, { pid: 11 }),
				line("timeout", 200),
			],
			sideOf,
		);
		hearts.to(3);
		assert.isAbove(hearts.hot(1), 3);
		assert.strictEqual(hearts.threes(1), 1);
		assert.strictEqual(hearts.swing(1), 7);
		assert.strictEqual(hearts.swing(0), -7);
		hearts.to(5);
		assert.strictEqual(hearts.fouls(11), 1);
		const sour = hearts.sour(11);
		assert.isAbove(sour, 1);
		hearts.to(6);
		assert.isBelow(hearts.sour(11), sour * 0.2);
		assert.strictEqual(hearts.crunch(), 0);
	});

	test("in a game: his arms his own for it, one thing at a time, the hand never there in a frame", () => {
		const { tl } = compileStepped("moods", 220);
		const B = bodyOf();
		const ways = new Set(
			Object.values(WAYS as Record<string, Way>).flatMap((w) =>
				w.arm?.anim ? [w.arm.anim as string] : [],
			),
		);
		let arms = 0;
		const jumps: string[] = [];
		for (const tr of tl.tracks.values()) {
			(tr.felt ?? []).forEach((f, i, all) => {
				assert.isAbove(f.t1, f.t0);
				assert.isAtMost(f.t1, all[i + 1]?.t0 ?? Infinity);
			});
			for (const g of tr.arms) {
				if (g.kind !== "as") {
					continue;
				}
				arms += 1;
				assert.isTrue(ways.has(g.anim!), g.anim);
				let was: number[] | undefined;
				for (let t = g.t0 - 100; t < g.t1 + 150; t += 20) {
					const st = evalPlayer(tl, tr.pid, t);
					if (!st.shown) {
						was = undefined;
						continue;
					}
					const sk = skeleton(B, poseOf(st));
					const now = [sk.armR.end, sk.armL.end].flatMap((p) => [
						p.f - sk.chest.f,
						p.s - sk.chest.s,
						p.u - sk.chest.u,
					]);
					if (was) {
						for (const k of [0, 3]) {
							const d = Math.hypot(
								now[k]! - was[k]!,
								now[k + 1]! - was[k + 1]!,
								now[k + 2]! - was[k + 2]!,
							);
							// (45 ft/s: a hand thrown down as hard as one goes.)
							if (d > 0.9) {
								jumps.push(`${tr.pid} ${g.anim} ${Math.round(t - g.t0)}`);
							}
						}
					}
					was = now;
				}
			}
		}
		assert.isAbove(arms, 8);
		assert.deepEqual(jumps, []);
	}, 240_000);

	test("drawn from the moment alone: the same after a cut, nothing on a man with nothing on him", () => {
		const { tl } = compileStepped("moods", 60);
		const feel = makeFeelings();
		let seen = 0;
		for (const tr of tl.tracks.values()) {
			for (const f of (tr.felt ?? []).slice(0, 4)) {
				const t = (f.t0 + Math.min(f.t1, f.t0 + 1200)) / 2;
				const st = evalPlayer(tl, tr.pid, t);
				if (!st.shown) {
					continue;
				}
				const read = (x: ReturnType<typeof feel>) => ({
					look: x[0]!.look,
					act: {
						...x[0]!.act!,
						on: undefined,
						feels: [...x[0]!.act!.feels],
					},
					bears: [...x[0]!.bears!],
				});
				const a = read(feel(tl, t, [st], []));
				feel(tl, f.t0 + 1, [st], []);
				const b = read(makeFeelings()(tl, t, [st], []));
				assert.deepEqual(a, b);
				seen += 1;
				const none = [st];
				assert.strictEqual(
					feel({ tracks: new Map() } as never, t, none, []),
					none,
				);
			}
		}
		assert.isAbove(seen, 5);
	}, 240_000);
});
