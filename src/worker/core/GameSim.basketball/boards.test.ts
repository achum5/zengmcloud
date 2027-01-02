import { afterAll, assert, beforeAll, describe, test } from "vitest";
import {
	boardSeconds,
	goesOut,
	kindOf,
	ownBoardOdds,
	type Miss,
	type MissedFrom,
} from "./boards.ts";
import { simRealGame } from "./realGameForTests.ts";

// WHOSE BOARD IT IS, BY THE MISS, AS IN THE NBA (play-by-play of 2023-24, 1,230
// games; how it was measured: threads/sim-engine/README.md).

const realRandom = Math.random;
const seeded = (seed: number) => () => {
	seed = (seed + 0x6d2b79f5) | 0;
	let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
	t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
	return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
beforeAll(() => {
	Math.random = seeded(11);
});
afterAll(() => {
	Math.random = realRandom;
});

const SET = { early: 0, late: 0, loose: undefined };
const miss = (from: MissedFrom, blocked = false): Miss => ({ from, blocked });

describe("off one miss", () => {
	test("the shooter's side has more of them from in close, fewest off free throws", () => {
		const own = (m: Miss) => ownBoardOdds(0.25, m, SET);
		assert.isAbove(own(miss("tip")), own(miss("rim")) - 0.001);
		assert.isAbove(own(miss("rim")), own(miss("post")));
		assert.isAbove(own(miss("post")), own(miss("three")) + 0.05);
		assert.isAbove(own(miss("three")), own(miss("ft")) + 0.1);
	});

	test("more with the defense on its way back, and still in a crowd after an own board", () => {
		const own = (look: Parameters<typeof ownBoardOdds>[2]) =>
			ownBoardOdds(0.25, miss("rim"), look);
		assert.isAbove(own({ ...SET, early: 0.8 }), own(SET) + 0.08);
		assert.isAbove(own({ ...SET, loose: 1 }), own(SET) + 0.06);
		// (Whoever shoots them, free throws are lined up for.)
		assert.strictEqual(
			ownBoardOdds(0.25, miss("ft"), { ...SET, early: 0.8 }),
			ownBoardOdds(0.25, miss("ft"), SET),
		);
	});

	test("rebounders count for more in close than where a three comes down", () => {
		assert.isAbove(
			kindOf(miss("rim")).ownPower,
			kindOf(miss("three")).ownPower + 2,
		);
		assert.isAbove(kindOf(miss("rim")).his, 1);
		assert.isBelow(kindOf(miss("three")).his, 0.5);
	});

	test("blocked, one in four goes out, most of them off the hand", () => {
		const N = 20_000;
		let kept = 0;
		let lost = 0;
		for (let i = 0; i < N; i++) {
			const out = goesOut(miss("rim", true));
			kept += out === "kept" ? 1 : 0;
			lost += out === "lost" ? 1 : 0;
		}
		assert.closeTo(kept / N, 0.185, 0.01);
		assert.closeTo(lost / N, 0.058, 0.01);
	});

	test("it is up about a second", () => {
		const all = Array.from({ length: 20_000 }, () =>
			boardSeconds(miss("three")),
		);
		const mean = all.reduce((sum, x) => sum + x, 0) / all.length;
		assert.closeTo(mean, 0.98, 0.05);
		assert.isAtLeast(Math.min(...all), 0.35);
		assert.isAtMost(Math.max(...all), 2.6);
	});

	test("one that goes out takes longer, a long one the most", () => {
		const mean = (from: "rim" | "three", blocked = false) => {
			let sum = 0;
			for (let i = 0; i < 20_000; i++) {
				sum += boardSeconds(miss(from, blocked), "kept");
			}
			return sum / 20_000;
		};
		assert.closeTo(mean("rim"), 1.95, 0.1);
		assert.closeTo(mean("three"), 2.5, 0.1);
		assert.closeTo(mean("three", true), 1.95, 0.1);
	});
});

describe("over whole games", () => {
	type Count = { all: number; own: number; out: number };
	const counts: Record<"rim" | "three" | "ft" | "blocked", Count> = {
		rim: { all: 0, own: 0, out: 0 },
		three: { all: 0, own: 0, out: 0 },
		ft: { all: 0, own: 0, out: 0 },
		blocked: { all: 0, own: 0, out: 0 },
	};
	// The shot clock on the next shot after a board of their own, off the rim
	let fullClock = 0;
	const GAMES = 120;

	beforeAll(async () => {
		for (let seed = 1; seed <= GAMES; seed++) {
			const { events } = await simRealGame(31000 + seed, { inOrder: true });
			const lines = (events as any[]).filter(
				(e) => e.type !== "stat" && e.type !== "sub",
			);
			for (const [i, e] of lines.entries()) {
				const kind = /^miss(AtRim|PutBack)/.test(e.type)
					? "rim"
					: e.type === "missTp"
						? "three"
						: e.type === "missFt"
							? "ft"
							: /^blk/.test(e.type)
								? "blocked"
								: undefined;
				const next = lines[i + 1];
				if (!kind || !next || !/^(orb|drb|outOfBounds)$/.test(next.type)) {
					continue;
				}
				const count = counts[kind];
				count.all += 1;
				count.out += next.type === "outOfBounds" ? 1 : 0;
				count.own += next.type === "orb" || next.on === "defense" ? 1 : 0;
				if (next.type === "orb" && kind !== "blocked") {
					const shot = lines[i + 2];
					if (/^fga/.test(shot?.type ?? "")) {
						fullClock = Math.max(fullClock, shot.shotClock);
					}
				}
			}
		}
	}, 60_000);

	test("own boards: most at the rim and off a block, a third as many off a free throw", () => {
		const own = ({ all, own }: Count) => own / all;
		// NBA .38, .24, .12 and .41
		assert.closeTo(own(counts.rim), 0.38, 0.05);
		assert.closeTo(own(counts.three), 0.235, 0.03);
		assert.closeTo(own(counts.ft), 0.115, 0.05);
		assert.closeTo(own(counts.blocked), 0.41, 0.05);
	});

	test("out of bounds: one blocked shot in four, one three in thirteen", () => {
		assert.closeTo(counts.blocked.out / counts.blocked.all, 0.25, 0.05);
		assert.closeTo(counts.three.out / counts.three.all, 0.076, 0.02);
	});

	test("an own board puts 14 on the shot clock", () => {
		assert.isAtMost(fullClock, 14);
		assert.isAbove(fullClock, 13);
	});
});
