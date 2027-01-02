import { afterAll, assert, beforeAll, describe, test } from "vitest";
import type { Miss, MissedFrom } from "./boards.ts";
import { simRealGame } from "./realGameForTests.ts";
import { FOULED, fouledOn, looseBallFoul, lostOn } from "./whistles.ts";

// WHAT STOPS A TRIP SHORT, AS IN THE NBA (play-by-play of 2023-24, 1,230 games;
// how it was measured: threads/sim-engine/README.md).

const realRandom = Math.random;
const seeded = (seed: number) => () => {
	seed = (seed + 0x6d2b79f5) | 0;
	let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
	t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
	return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
beforeAll(() => {
	Math.random = seeded(7);
});
afterAll(() => {
	Math.random = realRandom;
});

describe("one trip", () => {
	const SET = { early: 0, late: 0, loose: undefined };
	const layup = { probMake: 0.6, probMissAndFoul: 0.25, probAndOne: 0.09 };

	test("a shot is fouled more on the run, less as the clock runs out, and goes in as often", () => {
		const fouled = (look: Parameters<typeof fouledOn>[1]) => {
			const { probMake, probMissAndFoul } = fouledOn(layup, look);
			const foul = (1 - probMake) * probMissAndFoul;
			// Of those that count as shots
			assert.closeTo(probMake / (1 - foul), 0.6 / 0.9, 1e-9);
			return foul;
		};
		assert.closeTo(fouled(SET), 0.1, 1e-9);
		assert.isAbove(fouled({ ...SET, early: 0.85 }), 0.25);
		assert.isBelow(fouled({ ...SET, late: 1 }), 0.06);
		assert.isAbove(
			fouledOn(layup, { ...SET, early: 0.85 }).probAndOne,
			2 * layup.probAndOne,
		);
	});

	test("never more than it can be", () => {
		for (const probMake of [-0.1, 0, 0.5, 1, 1.2]) {
			for (const probMissAndFoul of [0, 0.5, 1]) {
				for (const early of [0, 1]) {
					const odds = fouledOn(
						{ probMake, probMissAndFoul, probAndOne: 0 },
						{ ...SET, early },
					);
					assert.isTrue(odds.probMake >= 0 && odds.probMake <= 1);
					assert.isTrue(
						odds.probMissAndFoul >= 0 && odds.probMissAndFoul <= 1 + 1e-9,
					);
				}
			}
		}
	});

	test("less goes wrong on a trip that starts up front", () => {
		assert.isBelow(FOULED.kept, FOULED.fresh - 0.2);
		assert.isBelow(FOULED.ownBoard, FOULED.fresh - 0.1);
	});

	test("good hands count for more than how often the ball is lost says", () => {
		const good = lostOn("fresh", 0.1, 0.14);
		const bad = lostOn("fresh", 0.18, 0.14);
		assert.isAbove(bad / good, 1.8 * 1.15);
		assert.strictEqual(lostOn("fresh", 0, 0), 0);
	});

	test("under the boards, most often off a three", () => {
		const N = 60_000;
		const of = (from: MissedFrom, blocked = false, fouls = 1) => {
			const miss: Miss = { from, blocked };
			const n = { other: 0, own: 0 };
			for (let i = 0; i < N; i++) {
				const foul = looseBallFoul(miss, fouls);
				if (foul) {
					n[foul] += 1 / N;
				}
			}
			return n;
		};
		const three = of("three");
		assert.closeTo(three.other, 0.0163, 0.003);
		assert.closeTo(three.own, 0.0107, 0.003);
		const ft = of("ft");
		assert.isBelow(ft.other, three.other / 2);
		assert.isAbove(ft.own, ft.other);
		assert.deepEqual(of("three", false, 0), { other: 0, own: 0 });
	});
});

describe("whole games", () => {
	const GAMES = 60;
	const games: any[][] = [];
	beforeAll(async () => {
		for (let seed = 1; seed <= GAMES; seed++) {
			games.push(
				(await simRealGame(52000 + seed, { inOrder: true })).events as any[],
			);
		}
	}, 60_000);
	const aGame = (is: (e: any) => boolean) =>
		games.reduce((sum, events) => sum + events.filter(is).length, 0) / GAMES;

	test("as many of each as in the NBA", () => {
		const lost = aGame((e) => e.type === "tov" || e.type === "stl");
		assert.closeTo(lost, 27.2, 2.5);
		const shooting = aGame((e) => /^pf(FG|TP)$|AndOne$/.test(e.type));
		// (19.6 and 4.9 in the NBA, and by rosters as good as its; fewer by these:
		// 16.4 +- .2 over 400 games.)
		assert.closeTo(shooting, 16.4, 2);
		assert.closeTo(
			aGame((e) => e.type.endsWith("AndOne")),
			4,
			1,
		);
		assert.closeTo(
			aGame((e) => e.kind === "charge" || e.kind === "screen"),
			3.1,
			0.9,
		);
		assert.closeTo(
			aGame((e) => e.pidLoose !== undefined),
			2.1,
			0.7,
		);
		assert.closeTo(
			aGame((e) => e.pidKicked !== undefined),
			0.75,
			0.45,
		);
		assert.closeTo(
			aGame((e) => e.type === "heldBall"),
			0.65,
			0.45,
		);
		assert.closeTo(
			aGame((e) => e.goaltend !== undefined),
			0.55,
			0.4,
		);
	});

	test("the lines fit together", () => {
		const seen = new Set<string>();
		for (const events of games) {
			const team = new Map<number, number>();
			for (const e of events) {
				if (e.type === "stat" && typeof e.pid === "number") {
					team.set(e.pid, e.t);
				}
			}
			const lines = events.filter(
				(e) => !/^(stat|sub|timeouts?|foulOut|injury)$/.test(e.type),
			);
			for (const [i, e] of lines.entries()) {
				const next = lines[i + 1];
				if (e.pidLoose !== undefined) {
					// Right off a miss, a man of the other side, and his ball - or his
					// two shots
					assert.match(lines[i - 1].type, /^(miss|blk)/);
					const his = team.get(e.pidLoose);
					assert.notStrictEqual(team.get(e.pid), his);
					if (e.type === "pfBonus") {
						assert.strictEqual(e.pidShooting, e.pidLoose);
						assert.match(next.type, /^(ft|missFt)$/);
						assert.strictEqual(team.get(next.pid), his);
						seen.add("shot two");
					} else if (/^fga/.test(next.type)) {
						assert.strictEqual(next.t, his);
						assert.isDefined(next.thrownIn);
						seen.add("thrown in");
					}
				}
				if (e.pidKicked !== undefined) {
					assert.strictEqual(e.on, "defense");
					assert.strictEqual(team.get(e.pidKicked), e.t);
					if (/^fga/.test(next.type)) {
						assert.strictEqual(next.t, 1 - e.t);
						seen.add("kicked");
					}
				}
				if (e.type === "heldBall") {
					// The two of them jump for it, at one of the three circles
					assert.strictEqual(team.get(e.pid), e.t);
					assert.notStrictEqual(team.get(e.pidBy), e.t);
					assert.strictEqual(next.type, "jumpBall");
					assert.sameMembers([next.pid, next.pid2], [e.pid, e.pidBy]);
					assert.strictEqual(team.get(next.pid), next.t);
					assert.include([19, 47, 75], next.circle);
					seen.add(next.pid === e.pid ? "kept" : "lost");
				}
				if (e.goaltend !== undefined) {
					assert.match(e.type, /^fg/);
					assert.notStrictEqual(team.get(e.goaltend), e.t);
				}
			}
		}
		assert.sameMembers(
			[...seen],
			["shot two", "thrown in", "kicked", "kept", "lost"],
		);
	});

	test("the original engine calls none of it", async () => {
		const { events } = await simRealGame(1, { engine: "original" });
		for (const e of events as any[]) {
			for (const key of ["pidLoose", "pidKicked", "circle", "goaltend"]) {
				assert.isUndefined(e[key]);
			}
		}
	});
});
