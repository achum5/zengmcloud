import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { guardsOf } from "../../../common/whoGuards.ts";
import { BLOCKS, Matchups, type Guard, type Won } from "./matchups.ts";
import { simRealGame } from "./realGameForTests.ts";

// WHO GUARDS WHOM, AS IN THE NBA (631 games its cameras tracked in 2015-16; how it
// was measured: threads/sim-engine/README.md).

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

let id = 0;
const man = (pos: string, big: number): Guard => ({
	id: id++,
	pos,
	compositeRating: {
		blocking: big,
		defenseInterior: big,
		defensePerimeter: 0.9 - big,
		dribbling: 1 - big,
		jumpBall: big,
		rebounding: big,
	},
});
// From the smallest to the biggest
const five = () => [
	man("PG", 0.2),
	man("SG", 0.35),
	man("SF", 0.5),
	man("PF", 0.65),
	man("C", 0.8),
];
const N = 400;
const share = (got: () => boolean, n = N) => {
	let yes = 0;
	for (let i = 0; i < n; i++) {
		yes += got() ? 1 : 0;
	}
	return yes / n;
};
const inPlace = (now: readonly number[]) => now.every((on, i) => on === i);

describe("a trip", () => {
	test("big on big and small on small, wherever they stand in the lineup", () => {
		const right = share(() => {
			const matchups = new Matchups();
			matchups.begin(five().toReversed(), five(), "dead");
			return matchups.now[0] === 4 && matchups.now[4] === 0;
		}, 200);
		assert.isAbove(right, 0.85);
	});

	test("the same men trip after trip, but for who takes whom on the run", () => {
		const [ours, theirs] = [five(), five()];
		const matchups = new Matchups();
		matchups.begin(ours, theirs, "dead");
		const often = (won: Won) => {
			const seen = new Map<string, number>();
			for (let i = 0; i < N; i++) {
				matchups.begin(ours, theirs, won);
				const now = matchups.now.join();
				seen.set(now, (seen.get(now) ?? 0) + 1 / N);
			}
			return Math.max(...seen.values());
		};
		assert.closeTo(often("dead"), 0.97, 0.03);
		assert.closeTo(often("basket"), 0.85, 0.05);
		assert.closeTo(often("board"), 0.67, 0.07);
	});

	test("an own board: everybody has who he had", () => {
		const [ours, theirs] = [five(), five()];
		const matchups = new Matchups();
		for (let i = 0; i < 50; i++) {
			matchups.begin(ours, theirs, "board");
			const now = [...matchups.now];
			matchups.begin(ours, theirs, undefined);
			assert.deepEqual(matchups.now, now);
		}
	});

	test("a man comes in and the others mostly keep theirs", () => {
		const kept = share(() => {
			const [ours, theirs] = [five(), five()];
			const matchups = new Matchups();
			matchups.begin(ours, theirs, "dead");
			const was = [...matchups.now];
			ours[2] = man("SF", 0.5);
			matchups.begin(ours, theirs, "dead");
			return was.filter((on, i) => on === matchups.now[i]).length >= 3;
		});
		assert.isAbove(kept, 0.9);
	});

	test("somebody else ends up on him more often the longer it takes, and on the run", () => {
		const traded = (early: number, seconds: number) =>
			share(() => {
				const matchups = new Matchups();
				matchups.begin(five(), five(), "dead");
				const was = [...matchups.now];
				const said = matchups.trades(1, early, seconds, 0);
				assert.equal(said !== undefined, was[1] !== matchups.now[1]);
				if (said !== undefined) {
					assert.equal(matchups.now[said], was[1]);
				}
				assert.sameMembers(matchups.now, was);
				return said !== undefined;
			}, 1500);
		assert.equal(traded(0, 0), 0);
		assert.closeTo(traded(0, 10), 0.16, 0.04);
		assert.closeTo(traded(1, 0), 0.39, 0.05);
	});

	test("with any number of men", () => {
		for (const n of [1, 2, 3, 7]) {
			const men = () => [...five(), ...five()].slice(0, n);
			const matchups = new Matchups();
			matchups.begin(men(), men(), "board");
			matchups.trades(0, 1, 20, -1);
			assert.sameMembers(
				matchups.now,
				Array.from({ length: n }, (_, i) => i),
			);
			assert.isFinite(matchups.blocksIt(0, "atRim"));
			assert.isFinite(matchups.contests(0, "atRim"));
		}
	});
});

describe("his say in it", () => {
	const [ours, theirs] = [five(), five()];
	const matchups = new Matchups();
	beforeAll(() => {
		do {
			matchups.begin(ours, theirs, "dead");
		} while (!inPlace(matchups.now));
	});

	test("a shot is blocked more with the shot blocker on it, and as many of them in all", () => {
		for (const type of Object.keys(BLOCKS) as (keyof typeof BLOCKS)[]) {
			const each = ours.map((_, i) => matchups.blocksIt(i, type));
			assert.isAbove(each[4]!, 1.2);
			assert.isBelow(each[0]!, 1);
			assert.closeTo(
				each.reduce((sum, x) => sum + x / 5, 0),
				1,
				1e-9,
			);
		}
	});

	test("a better defender makes it harder than a worse one, and that evens out over the five", () => {
		for (const type of ["atRim", "lowPost", "midRange"] as const) {
			const each = ours.map((_, i) => matchups.contests(i, type));
			assert.closeTo(
				each.reduce((sum, x) => sum + x, 0),
				0,
				1e-9,
			);
		}
		assert.isAbove(
			matchups.contests(4, "atRim"),
			matchups.contests(0, "atRim"),
		);
	});
});

describe("whole games", () => {
	// How often it was his man who did it (the NBA's)
	const NBA = {
		"blocked at the rim": 0.46,
		"fouled on the shot": 0.61,
		"stripped of it": 0.48,
		"his pass picked off": 0.17,
		"board off a three": 0.05,
	};
	const did = new Map<string, number[]>();
	const count = (what: keyof typeof NBA, his: boolean) =>
		did.set(what, [...(did.get(what) ?? []), his ? 1 : 0]);
	let [trips, same, known] = [0, 0, 0];

	beforeAll(async () => {
		for (let seed = 1; seed <= 30; seed++) {
			const { events, players } = await simRealGame(seed, { inOrder: true });
			const team = new Map(players.map((p) => [p.pid, p.team]));
			const on = new Set<number>();
			const has = [new Map<number, number>(), new Map<number, number>()];
			let guards = new Map<number, number>();
			let shot: { pid: number; type: string } | undefined;
			for (const e of events as any[]) {
				if (e.type === "stat" && e.s === "gs") {
					on.add(e.pid);
				} else if (e.type === "sub") {
					for (const pid of e.pidsOff) {
						on.delete(pid);
					}
					for (const pid of e.pids) {
						on.add(pid);
					}
				}
				if (e.guards) {
					const def = team.get(e.guards[0])!;
					const side = (t: number) => [...on].filter((p) => team.get(p) === t);
					const said = guardsOf(e.guards, side(def === 0 ? 1 : 0), side(def));
					assert.isDefined(said, `who is on the floor, ${seed}`);
					guards = said!;
					trips += 1;
					for (const [pid, by] of guards) {
						known += has[def]!.has(pid) ? 1 : 0;
						same += has[def]!.get(pid) === by ? 1 : 0;
					}
					has[def] = guards;
				}
				if (e.type.startsWith("fga")) {
					shot = { pid: e.pid, type: e.type };
				} else if (e.type === "blkAtRim") {
					count("blocked at the rim", guards.get(shot!.pid) === e.pid);
					shot = undefined;
				} else if (e.type === "pfFG" || e.type === "pfTP") {
					count("fouled on the shot", guards.get(e.pidShooting) === e.pid);
				} else if (e.type === "stl") {
					count(
						e.kind === "badPass" ? "his pass picked off" : "stripped of it",
						guards.get(e.pidTov) === e.pid,
					);
				} else if (e.type === "drb" && shot?.type === "fgaTp") {
					count("board off a three", guards.get(shot.pid) === e.pid);
				}
			}
		}
	}, 60_000);

	test("every trip says who has whom, the same man most of the time", () => {
		assert.isAbove(trips / 30, 200);
		assert.closeTo(same / known, 0.72, 0.06);
	});

	test("the man on him does as much of it as in the NBA", () => {
		for (const [what, nba] of Object.entries(NBA)) {
			const all = did.get(what)!;
			assert.closeTo(
				all.reduce((sum, x) => sum + x, 0) / all.length,
				nba,
				0.03 + 1.2 / Math.sqrt(all.length),
				what,
			);
		}
	});

	test("the original engine says nothing of it", async () => {
		const { events } = await simRealGame(1, { engine: "original" });
		for (const e of events as any[]) {
			assert.isUndefined(e.guards);
		}
	});
});
