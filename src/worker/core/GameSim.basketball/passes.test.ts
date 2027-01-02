import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { touchesOf, type Ended, type WonBy } from "./passes.ts";
import { simRealGame } from "./realGameForTests.ts";
import { setUp } from "./shotOdds.ts";

// WHO HAS IT ON THE WAY, AS IN THE NBA (258 games its cameras tracked in 2015-16;
// how it was measured: threads/sim-engine/README.md).

const realRandom = Math.random;
const seeded = (seed: number) => () => {
	seed = (seed + 0x6d2b79f5) | 0;
	let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
	t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
	return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
beforeAll(() => {
	Math.random = seeded(5);
});
afterAll(() => {
	Math.random = realRandom;
});

// From the point guard to the center
const five = [0.72, 0.6, 0.52, 0.46, 0.4].map((passing, i) => ({
	compositeRating: { passing, rebounding: 0.3 + 0.1 * i },
}));
const only = (i: number) => five.map((_, j) => (i === j ? 1 : 0));
const mean = (xs: number[]) => xs.reduce((sum, x) => sum + x, 0) / xs.length;

const trips = ({
	won = "board",
	ended = { how: "alone", shot: "mid" },
	begins,
	to,
	passer,
	thrower,
	seconds,
	n = 600,
}: {
	won?: WonBy;
	ended?: Ended;
	begins: number[] | undefined;
	to?: number;
	passer?: number;
	thrower?: number;
	seconds: number;
	n?: number;
}) =>
	Array.from({ length: n }, () =>
		touchesOf({
			won,
			ended,
			five,
			begins,
			passer,
			thrower,
			endsWith: (i) => to === undefined || i === to,
			seconds,
			random: Math.random,
		}),
	);

describe("a trip", () => {
	test("goes from who had it first to who has it last, one man at a time", () => {
		for (const seconds of [0, 0.2, 3, 12, 24]) {
			for (const passer of [undefined, 2]) {
				for (const way of trips({
					ended: { how: passer ? "assisted" : "alone", shot: "three" },
					begins: only(4),
					to: 1,
					passer,
					seconds,
					n: 60,
				})) {
					assert.equal(way[0]!.man, 4);
					assert.equal(way[0]!.at, 0);
					assert.equal(way.at(-1)!.man, 1);
					if (passer) {
						assert.equal(way.at(-2)!.man, passer);
					}
					for (const [i, { man, at }] of way.entries()) {
						assert.isAtMost(at, seconds);
						if (i > 0) {
							assert.notEqual(man, way[i - 1]!.man);
							assert.isAtLeast(at, way[i - 1]!.at);
						}
					}
				}
			}
		}
	});

	test("the longer it is, the more passes, as many as there", () => {
		const passes = (seconds: number) =>
			mean(
				[0, 1, 2, 3, 4].flatMap((to) =>
					trips({
						begins: [1, 1, 1, 1, 1],
						to,
						seconds,
						n: 200,
					}).map((way) => way.length - 1),
				),
			);
		assert.closeTo(passes(2), 0.3, 0.2);
		assert.closeTo(passes(10), 1.9, 0.4);
		assert.closeTo(passes(20), 3.7, 0.5);
	});

	test("a catch and shoot takes a second, however long the trip", () => {
		for (const seconds of [6, 20]) {
			const last = trips({
				ended: { how: "assisted", shot: "three" },
				begins: only(0),
				to: 2,
				passer: 1,
				seconds,
			})
				.map((way) => seconds - way.at(-1)!.at)
				.toSorted((a, b) => a - b);
			assert.closeTo(last[300]!, 0.9, 0.2);
		}
	});

	test("a board finds the guard, and a guard who has it keeps it", () => {
		const from = trips({ begins: only(4), to: 2, seconds: 14 });
		const first = from
			.filter((way) => way.length > 2)
			.map((way) => way[1]!.man);
		const share = (i: number) =>
			first.filter((man) => man === i).length / first.length;
		assert.isAbove(share(0), 2 * share(3));
		const kept = (i: number) =>
			mean(
				trips({ begins: only(i), to: 2, seconds: 14 }).map((way) =>
					way.length > 1 ? way[1]!.at : 14,
				),
			);
		assert.isAbove(kept(0), 1.5 * kept(4));
	});

	test("a little better among men all alike counts for a lot", () => {
		const first = (spread: number) => {
			const alike = five.map((_, i) => ({
				compositeRating: { passing: 0.55 - spread * i, rebounding: 0.5 },
			}));
			const ways = Array.from({ length: 2000 }, () =>
				touchesOf({
					won: "dead",
					ended: { how: "alone", shot: "mid" },
					five: alike,
					begins: undefined,
					endsWith: () => true,
					seconds: 12,
					random: Math.random,
				}),
			);
			return ways.filter((way) => way[0]!.man === 0).length / ways.length;
		};
		// A quarter as far apart, half as sure: not a quarter
		assert.isAbove(first(0.06), 0.33);
		assert.closeTo(first(0.015) - 0.2, (first(0.06) - 0.2) / 2, 0.035);
	});

	test("nobody catches his own tip", () => {
		for (const seconds of [1, 12]) {
			for (const way of Array.from({ length: 200 }, () =>
				touchesOf({
					won: "dead",
					ended: { how: "alone", shot: "rim" },
					five,
					begins: undefined,
					jumper: 0,
					endsWith: (i) => i === 0,
					seconds,
					random: Math.random,
				}),
			)) {
				assert.notEqual(way[0]!.man, 0);
				assert.equal(way.at(-1)!.man, 0);
			}
		}
	});

	test("thrown in to the man who goes right up with it", () => {
		const his = (seconds: number) =>
			mean(
				trips({
					won: "dead",
					begins: [1, 1, 1, 1, 0],
					thrower: 4,
					to: 1,
					seconds,
				}).map((way) => (way[0]!.man === 1 ? 1 : 0)),
			);
		assert.isAbove(his(1), 0.6);
		assert.closeTo(his(16), 0.25, 0.1);
	});

	test("with any number of men, and nobody known to have it first", () => {
		for (let men = 1; men <= 5; men++) {
			const way = touchesOf({
				won: "dead",
				ended: { how: "stopped" },
				five: five.slice(0, men),
				begins: undefined,
				endsWith: () => true,
				seconds: 9,
				random: Math.random,
			});
			assert.isAtLeast(way.length, 1);
		}
	});
});

test("a pass makes the shot, and as many go in, as many of them off one", () => {
	for (const ofBaskets of [0, 0.3, 0.6, 0.98]) {
		const { ofShots, times } = setUp(ofBaskets, "atRim");
		assert.isAtMost(ofShots, ofBaskets);
		assert.closeTo(
			ofShots * times.passed + (1 - ofShots) * times.alone,
			1,
			1e-9,
		);
		assert.closeTo(ofShots * times.passed, ofBaskets, 1e-9);
	}
});

describe("over whole games", () => {
	let games: { events: any[] }[];
	beforeAll(async () => {
		games = [];
		for (let seed = 0; seed < 12; seed++) {
			games.push((await simRealGame(seed + 1)) as any);
		}
	}, 60_000);

	test("the play-by-play says who had it on every trip, as it says the rest", () => {
		let passes = 0;
		let seconds = 0;
		// (Between two passes.)
		const held: number[] = [];
		for (const { events } of games) {
			let touches: [number, number][] | undefined;
			let had: number | undefined;
			let tips: number | undefined;
			for (const e of events) {
				if (e.touches) {
					touches = e.touches as [number, number][];
					const [first] = touches;
					const last = touches.at(-1)!;
					for (const [i, [pid, clock]] of touches.entries()) {
						if (i > 0) {
							assert.notEqual(pid, touches[i - 1]![0]);
							assert.isAtMost(clock, touches[i - 1]![1]);
							if (i < touches.length - 1) {
								held.push(clock - touches[i + 1]![1]);
							}
						}
					}
					assert.isAtLeast(last[1], e.clock - 0.06);
					if (e.thrownIn) {
						assert.equal(first![0], e.thrownIn[1]);
						assert.notEqual(first![0], e.thrownIn[0]);
					} else if (had !== undefined) {
						assert.equal(first![0], had);
					} else if (tips !== undefined) {
						assert.notEqual(first![0], tips);
					}
					if (e.type.startsWith("fga")) {
						assert.equal(last[0], e.pid);
					} else if (e.type === "stl") {
						assert.equal(last[0], e.pidTov);
					}
					passes += touches.length - 1;
					seconds += first![1] - e.clock;
				} else if (e.type.startsWith("fga") && !/PutBack|TipIn/.test(e.type)) {
					assert.fail(`nobody had it: ${JSON.stringify(e)}`);
				}
				if (typeof e.pidAst === "number") {
					const passer = touches!.at(-2)?.[0];
					if (passer !== undefined) {
						assert.equal(passer, e.pidAst);
					}
				}
				if (e.type !== "stat" && e.type !== "sub") {
					tips = e.type === "jumpBall" ? e.pid : undefined;
				}
				had =
					e.type === "drb" || e.type === "orb" || e.type === "stl"
						? e.pid
						: undefined;
			}
		}
		// (12.2 there)
		assert.closeTo((passes / seconds) * 60, 12.6, 0.9);
		// (.107, .317 and .642 there)
		const within = (s: number) =>
			held.filter((x) => x < s + 0.05).length / held.length;
		assert.closeTo(within(0.8), 0.12, 0.03);
		assert.closeTo(within(1.5), 0.33, 0.04);
		assert.closeTo(within(3), 0.64, 0.04);
	});

	test("the original engine says nothing of it", async () => {
		const { events } = await simRealGame(1, { engine: "original" });
		for (const e of events as any[]) {
			assert.isUndefined(e.touches);
		}
	});
});
