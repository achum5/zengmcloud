import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { simRealGame } from "./realGameForTests.ts";
import {
	catcher,
	howLost,
	meantFor,
	otherWay,
	soonKind,
	STARTS_AT,
	thrower,
	upFront,
	whereLost,
	type Man,
} from "./turnovers.ts";

// WHAT HAPPENS TO THE BALL, AS IN THE NBA (play-by-play of 2023-24, 1,230 games;
// places and throw-ins from 98 tracked ones; how it was measured:
// threads/sim-engine/README.md).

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

const man = (of: Partial<Man["compositeRating"]> = {}): Man => ({
	compositeRating: {
		blocking: 0.5,
		dribbling: 0.5,
		passing: 0.5,
		shootingAtRim: 0.5,
		shootingThreePointer: 0.5,
		usage: 0.5,
		...of,
	},
});
const guard = man({
	blocking: 0.3,
	dribbling: 0.75,
	passing: 0.75,
	usage: 0.6,
});
const big = man({ blocking: 0.75, dribbling: 0.25, passing: 0.35 });
const five = [guard, man(), man(), man(), big];

const N = 4000;
const shares = <T extends string>(draw: () => T) => {
	const n: Partial<Record<T, number>> = {};
	for (let i = 0; i < N; i++) {
		const x = draw();
		n[x] = (n[x] ?? 0) + 1 / N;
	}
	return (x: T) => n[x] ?? 0;
};
const quantile = (list: number[], q: number) =>
	list.toSorted((a, b) => a - b)[Math.floor(q * list.length)]!;

describe("one turnover", () => {
	const dead = {
		p: man(),
		five,
		stolen: false,
		latest: 20,
		runsOut: true,
		fouls: 1,
	};

	test("stolen, it is a pass picked off or the ball knocked loose; a passer's is a pass", () => {
		const of = (p: Man) =>
			shares(() => howLost({ ...dead, p, stolen: true }).kind);
		const [his, bigs] = [of(guard), of(big)];
		assert.closeTo(of(man())("badPass"), 0.62, 0.05);
		assert.isAbove(his("badPass"), bigs("badPass") + 0.1);
		assert.closeTo(his("badPass") + his("lostBall"), 1, 1e-6);
	});

	test("big men set screens that move and stand in the lane, guards throw it away", () => {
		const of = (p: Man) => shares(() => howLost({ ...dead, p }).kind);
		const [his, bigs] = [of(guard), of(big)];
		assert.isAbove(bigs("screen"), 4 * his("screen"));
		assert.isAbove(bigs("threeSeconds"), his("threeSeconds"));
		assert.isAbove(his("badPass"), 2 * bigs("badPass"));
	});

	test("only what can happen: fouls where they are called, nobody to pass to, time left", () => {
		const never = (
			kinds: string[],
			of: Partial<Parameters<typeof howLost>[0]>,
		) => {
			const share = shares(() => howLost({ ...dead, ...of }).kind);
			for (const kind of kinds) {
				assert.strictEqual(share(kind as "travel"), 0, kind);
			}
		};
		never(["charge", "screen"], { fouls: 0 });
		never(["badPass", "screen"], { five: [dead.p] });
		never(["shotClock"], { runsOut: false });
		never(["threeSeconds", "backcourt"], { latest: 3 });
		assert.strictEqual(soonKind("screen", 2), "charge");
		assert.strictEqual(soonKind("screen", 9), "screen");
	});

	test("meant for any of the others", () => {
		for (let i = 0; i < 200; i++) {
			assert.notStrictEqual(meantFor(guard, five), guard);
		}
	});

	test("all over their half of the floor once they are set, on the way up before", () => {
		const depths = (seconds: number, startsAt: number) =>
			Array.from(
				{ length: N },
				() => whereLost("lostBall", seconds, startsAt)[0],
			);
		const set = depths(12, STARTS_AT.board);
		assert.closeTo(quantile(set, 0.5), 15, 3);
		assert.isBelow(quantile(set, 0.95), 35);
		const early = depths(2, STARTS_AT.board);
		assert.isAbove(quantile(early, 0.5), 60);
		const between = depths(4, STARTS_AT.board);
		assert.isAbove(quantile(between, 0.9), 47);
		assert.isBelow(quantile(between, 0.25), 30);
		for (const seconds of [0, 3, 24]) {
			for (const kind of ["badPass", "stepOut", "backcourt"] as const) {
				const [depth, across] = whereLost(kind, seconds, otherWay(10));
				assert.isTrue(depth >= 0 && depth <= 94 && across >= 0 && across <= 50);
				if (kind === "backcourt") {
					assert.isFalse(upFront(depth));
				}
			}
		}
	});

	test("after a basket a big man throws it in, to who brings it up", () => {
		let bigThrows = 0;
		let guardGets = 0;
		for (let i = 0; i < N; i++) {
			const throws = thrower("basket", five);
			const gets = catcher("basket", five, throws);
			assert.notStrictEqual(throws, gets);
			bigThrows += throws === big ? 1 / N : 0;
			guardGets += gets === guard ? 1 / N : 0;
		}
		assert.isAbove(bigThrows, 0.5);
		assert.isAbove(guardGets, 0.6);
	});
});

describe("whole games", () => {
	const games: any[][] = [];
	beforeAll(async () => {
		for (let seed = 1; seed <= 12; seed++) {
			games.push((await simRealGame(seed)).events);
		}
	}, 60_000);

	test("every way of losing it about as often as in the NBA", () => {
		const n: Record<string, number> = {};
		for (const events of games) {
			for (const e of events) {
				if (e.type === "tov" || e.type === "stl") {
					assert.isString(e.kind);
					assert.lengthOf(e.spot, 2);
					const kind = `${e.type} ${e.kind}`;
					n[kind] = (n[kind] ?? 0) + 1;
				}
			}
		}
		const all = Object.values(n).reduce((sum, x) => sum + x, 0);
		const share = (...kinds: string[]) =>
			kinds.reduce((sum, kind) => sum + (n[kind] ?? 0), 0) / all;
		// (NBA: 35%, 21%, 12%, 12%.)
		assert.closeTo(share("stl badPass"), 0.35, 0.08);
		assert.closeTo(share("stl lostBall"), 0.2, 0.07);
		assert.closeTo(share("tov badPass"), 0.13, 0.06);
		assert.closeTo(share("tov charge", "tov screen"), 0.12, 0.06);
	});

	test("the lines fit together", () => {
		for (const events of games) {
			const fouls = new Map<number, number>();
			const team = new Map<number, number>();
			let throwsIn: "must" | "can't" | undefined;
			for (const e of events) {
				if (e.type === "stat") {
					if (e.pid !== undefined && e.pid !== null) {
						team.set(e.pid, e.t);
					}
					if (e.s === "pf") {
						fouls.set(e.pid, (fouls.get(e.pid) ?? 0) + e.amt);
					}
					continue;
				}
				if (e.thrownIn) {
					const [throws, gets] = e.thrownIn;
					assert.notStrictEqual(throws, gets);
					assert.strictEqual(team.get(throws), team.get(gets));
					assert.notStrictEqual(throwsIn, "can't", e.type);
				} else if (
					throwsIn === "must" &&
					/^(fga|tov|stl|pf|outOfBounds)/.test(e.type)
				) {
					assert.fail(`${e.type} with nobody throwing it in`);
				}
				if (
					/^(fga|tov|stl|pf|outOfBounds|heldBall|timeout|endOfPeriod|period)/.test(
						e.type,
					)
				) {
					throwsIn = undefined;
				}
				if (e.type === "stl") {
					// Live, always
					assert.isFalse(e.outOfBounds);
					throwsIn = "can't";
				} else if (e.type === "drb" || e.type === "orb") {
					throwsIn = "can't";
				} else if (e.type === "tov") {
					throwsIn = "must";
					if (e.kind === "shotClock") {
						assert.strictEqual(e.shotClock, 0);
					}
					if (e.kind === "fiveSeconds") {
						assert.strictEqual(e.thrownIn[0], e.pid);
					}
				}
				if (e.pidTo !== undefined) {
					const victim = e.type === "stl" ? e.pidTov : e.pid;
					assert.strictEqual(e.kind, "badPass");
					assert.notStrictEqual(e.pidTo, victim);
					assert.strictEqual(team.get(e.pidTo), team.get(victim));
				}
				if (e.type === "foulOut") {
					assert.strictEqual(fouls.get(e.pid), 6);
				}
			}
		}
	});

	test("the original engine says none of it", async () => {
		const { events } = await simRealGame(1, { engine: "original" });
		for (const e of events) {
			assert.isUndefined(e.kind);
			assert.isUndefined(e.thrownIn);
		}
	});
});
