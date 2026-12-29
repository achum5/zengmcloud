import { beforeAll, describe, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import {
	helpsOff,
	type LeftFor,
	lateBy,
	ORDINARY,
	ownLate,
	type Read,
	readsOf,
	whereSeen,
	type Wits,
	witsOf,
} from "./reads.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
let N: Nets;
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
});

const cases = fx as unknown as {
	start: LearnedStart;
	result: LearnedResult;
}[];

// One man, every rating the same.
const rated = (v: number): number[] => {
	const { keys, mu, sd } = N.settings.rt!;
	return [...keys.map((_, k) => (v - mu[k]!) / sd[k]!), 1];
};

// (An ordinary man but for these.)
const man = (his: Partial<Record<string, number>>): Wits => {
	const { keys, mu, sd } = N.settings.rt!;
	return witsOf(
		[...keys.map((key, k) => ((his[key] ?? 50) - mu[k]!) / sd[k]!), 1],
		0,
		N.settings.rt!,
	);
};

describe("what a defender sees, and when", () => {
	test("the better he guards the sooner, an ordinary man a tenth ahead", () => {
		const at = (v: number) => witsOf(rated(v), 0, N.settings.rt!);
		expect(ownLate(at(80))).toBeLessThan(ownLate(at(52)));
		expect(ownLate(at(52))).toBeLessThan(ownLate(at(30)));
		expect(ownLate(ORDINARY)).toBeCloseTo(-1);
		expect(ownLate(at(52)) - ownLate(ORDINARY)).toBeCloseTo(0, 0);
		// (A man nobody has ratings for is an ordinary one.)
		expect(witsOf(rated(80).fill(0), 0, N.settings.rt!)).toEqual(ORDINARY);
		// On the ball it goes by who has it, too - and nobody is late by more
		// than an eye can follow.
		const quick = man({ hgt: 35, spd: 75, drb: 80 });
		expect(ownLate(at(52), quick)).toBeGreaterThan(ownLate(at(52), ORDINARY));
		expect(ownLate(at(0), quick)).toBeLessThanOrEqual(5);
	});

	test("a small quick man who handles it gets by, a tall slow shooter does not", () => {
		const best = man({ hgt: 35, spd: 75, drb: 80 }).goes;
		const some = man({ hgt: 45, spd: 58, drb: 55 }).goes;
		const shooter = man({ hgt: 55, spd: 40, drb: 35 }).goes;
		expect(best).toBeGreaterThan(some + 0.8);
		expect(some).toBeGreaterThan(shooter + 0.8);
		// (And on a basket he makes his own way to, his man is beaten oftener.)
		const often = (goes: number) => {
			let k = 0;
			let all = 0;
			const wits = [{ ...ORDINARY, goes }, ORDINARY, ORDINARY];
			for (let n = 0; n < 500; n++) {
				all += readsOf(
					{ kind: "rim", made: true },
					false,
					60,
					1,
					2,
					wits,
					() => ((k += 0.618034), k % 1),
					0,
				).filter((r) => r.what === "beaten").length;
			}
			return all / 500;
		};
		expect(often(1.5)).toBeGreaterThan(often(-1.5) + 0.2);
	});

	test("he goes by where they were, or by where they are on their way to", () => {
		// (One man, a foot a tenth along the floor.)
		const gen = Array.from({ length: 400 }, (_, k) =>
			k % 20 === 0 ? k / 20 : 25,
		);
		expect(whereSeen(gen, 0, 10, 0, 0)).toBeCloseTo(10);
		expect(whereSeen(gen, 0, 10, 0, 3.5)).toBeCloseTo(6.5);
		expect(whereSeen(gen, 0, 10, 0, -2)).toBeCloseTo(12);
		expect(whereSeen(gen, 0, 10, 1, 3.5)).toBeCloseTo(25);
	});

	test("he looks away, sees nothing new, and is late when he looks again", () => {
		const lost: Read = { who: 6, what: "lost", at: 30, long: 10 };
		expect(lateBy(lost, 29)).toBeCloseTo(0);
		expect(lateBy(lost, 35)).toBeCloseTo(5);
		expect(lateBy(lost, 40)).toBeCloseTo(10);
		expect(lateBy(lost, 50)).toBeCloseTo(5);
		expect(lateBy(lost, 90)).toBeCloseTo(0);
		expect(lateBy({ ...lost, what: "help", long: -6 }, 60)).toBeCloseTo(-6);
	});

	test("a basket at the rim is somebody's doing, a weak defender's more often", () => {
		let k = 0;
		const draw = () => ((k += 0.618034), k % 1);
		const often = (his: Wits) => {
			let all = 0;
			for (let n = 0; n < 500; n++) {
				const got = readsOf(
					{ kind: "rim", made: true },
					true,
					100,
					6,
					7,
					Array.from({ length: 10 }, (_, m) => (m === 6 ? his : ORDINARY)),
					draw,
				);
				all += got.find((q) => q.who === 6)?.long ?? 0;
			}
			return all / 500;
		};
		const weak = often({ on: -1.5, off: -1.5, goes: 0 });
		const strong = often({ on: 1.5, off: 1.5, goes: 0 });
		expect(weak).toBeGreaterThan(1.8 * strong);
		expect(strong).toBeGreaterThan(2);
		// (No more than the rim's, for now, and nothing of a play with no shot.)
		const ten = Array.from({ length: 10 }, () => ORDINARY);
		expect(
			readsOf({ kind: "three", made: true }, true, 90, 6, 7, ten, draw),
		).toEqual([]);
		expect(readsOf({ kind: "rim" }, true, 90, 6, 7, ten, draw)).toEqual([]);
	});

	test("off the man it goes to next he helps, the most as it is thrown", () => {
		const off = (what: LeftFor, goes: number) =>
			helpsOff(ORDINARY, undefined, what, goes);
		expect(off("three", 0)).toBeGreaterThan(off("out", 0));
		expect(off("two", 0)).toBeGreaterThan(off("out", 0));
		expect(off("out", 0)).toBeGreaterThan(off("in", 0));
		for (const what of ["three", "two", "out", "in"] as const) {
			expect(off(what, 5)).toBeGreaterThan(off(what, 20));
			expect(off(what, 90)).toBe(off(what, 30));
		}
	});

	test("off a man who is to shoot a three, the weaker, and off the poorer shooter, the farther", () => {
		const weak = { on: 0, off: -1, goes: 0 };
		const strong = { on: 0, off: 1, goes: 0 };
		expect(helpsOff(weak, 58, "three", 5)).toBeGreaterThan(
			helpsOff(strong, 58, "three", 5),
		);
		expect(helpsOff(ORDINARY, 40, "three", 5)).toBeGreaterThan(
			helpsOff(ORDINARY, 75, "three", 5),
		);
	});

	test("played: on a layup that goes in his man is farther off him than on a miss", () => {
		const off = { made: 0, missed: 0 };
		let n = 0;
		for (const [q, { start, result }] of cases.entries()) {
			if (result.kind !== "rim" || result.on !== undefined) {
				continue;
			}
			for (let seed = 1; seed <= 14; seed++) {
				for (const made of [true, false]) {
					const g = playLearned(N, start, { ...result, made }, q * 37 + seed);
					const last = g.frames.at(-1)!;
					const m = last.mu[result.shooter]!;
					off[made ? "made" : "missed"] += Math.min(
						15,
						Math.hypot(
							last.xy[2 * m]! - last.xy[2 * result.shooter]!,
							last.xy[2 * m + 1]! - last.xy[2 * result.shooter + 1]!,
						),
					);
				}
				n++;
			}
		}
		expect(n).toBeGreaterThan(0);
		// (NBA men, 81 games: a foot more; 910 of ours, 1.9.)
		expect(off.made / n - off.missed / n).toBeGreaterThan(0.6);
	}, 240_000);
});
