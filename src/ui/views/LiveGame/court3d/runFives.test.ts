import { describe, expect, test } from "vitest";
import { pickRun } from "./runFives.ts";
import { hash01 } from "./stepper.ts";

const men = [
	{ depth: 84, across: 20, up: 2, over: 0 },
	{ depth: 80, across: 33, up: 4, over: 1 },
	{ depth: 72, across: 10, up: 5, over: -1 },
	{ depth: 86, across: 26, up: 1, over: 1 },
	{ depth: 88, across: 22, up: 0, over: 0 },
];
const runs = (from = men, s?: number) =>
	Array.from({ length: 300 }, (_, n) =>
		pickRun("live", from, (k) => hash01(k * 67 + 3, n), s),
	);

test("the ball at 38 ft, the mates where NBA ones were by then", () => {
	const all = runs();
	expect(runs()).toEqual(all);
	expect(new Set(all.map((s) => JSON.stringify(s))).size).toBeGreaterThan(15);
	let near = 0;
	for (const [him, ...mates] of all) {
		expect(Math.hypot(him!.depth - 5.25, him!.across - 25)).toBeGreaterThan(35);
		expect(Math.hypot(him!.depth - 5.25, him!.across - 25)).toBeLessThan(43);
		for (const m of mates) {
			expect(m.across).toBeGreaterThanOrEqual(0);
			expect(m.across).toBeLessThanOrEqual(50);
			near +=
				Math.hypot(m.depth - him!.depth, m.across - him!.across) < 12 ? 1 : 0;
		}
	}
	// (NBA: 25 in 100 trips.)
	expect(near / all.length).toBeLessThan(0.45);
});

test("nobody is asked to be where he can't get to", () => {
	const far = (s: number) =>
		runs(men, s).reduce(
			(sum, r) =>
				sum +
				r.filter(
					(p, k) =>
						Math.hypot(p.depth - men[k]!.depth, p.across - men[k]!.across) >
						25 * s,
				).length,
			0,
		) / 300;
	expect(far(3)).toBeLessThan(0.15);
});

test("as far up it as NBA men by then, farther the longer it takes", () => {
	const depths = (from: typeof men, s: number) => {
		const all = runs(from, s).map((r) =>
			r
				.slice(1)
				.map((p) => p.depth)
				.sort((a, b) => a - b),
		);
		return [0, 1, 2, 3].map(
			(k) => all.reduce((sum, r) => sum + r[k]!, 0) / all.length,
		);
	};
	// (NBA, 4 to 4.5 s: 18, 29, 40, 52 ft from the baseline; 5 to 6 s: 14, 24,
	// 34, 46.)
	const [first, second, third, last] = depths(men, 4.2);
	expect(Math.abs(first! - 18)).toBeLessThan(5);
	expect(Math.abs(second! - 29)).toBeLessThan(5);
	expect(Math.abs(third! - 40)).toBeLessThan(5);
	expect(Math.abs(last! - 52)).toBeLessThan(6);
	const longer = depths(men, 5.5);
	expect(longer[1]!).toBeLessThan(second! - 2);
	// (And the farther up it the harder they are going as it is won.)
	const off = depths(
		men.map((m) => ({ ...m, up: m.up + 4 })),
		4.2,
	);
	expect(off[0]!).toBeLessThan(first! - 1);
});

test("few off a live ball go over to the other side of the floor", () => {
	// (Off the glass: near the ball, the ball toward the middle.)
	const five = [
		{ depth: 85, across: 20, up: 2, over: 0 },
		{ depth: 82, across: 33, up: 4, over: 1 },
		{ depth: 72, across: 11, up: 5, over: -1 },
		{ depth: 86, across: 32, up: 1, over: 1 },
		{ depth: 78, across: 14, up: 0, over: 0 },
	];
	const all = runs(five, 4);
	const over = all
		.flatMap((r) =>
			r.slice(1).map((p, j) => (p.across - 25) * (five[j + 1]!.across - 25)),
		)
		.filter((d) => d < 0).length;
	// (NBA men off a defensive board: 18%.)
	expect(over / (4 * all.length)).toBeLessThan(0.3);
});

test("the mirror of the same five goes to the mirror of the same places", () => {
	const flipped = men.map((m) => ({
		...m,
		across: 50 - m.across,
		over: -m.over,
	}));
	const all = runs();
	expect(
		runs(flipped).map((r) => r.map((p) => ({ ...p, across: 50 - p.across }))),
	).toEqual(all);
});

describe("off a basket", () => {
	// (The man it is thrown in to, the one throwing it, three more: the whole
	// floor ahead of them.)
	const five = [
		{ depth: 78, across: 27, up: 1, over: 0 },
		{ depth: 91, across: 22, up: 0, over: 0 },
		{ depth: 82, across: 12, up: 3, over: 0 },
		{ depth: 74, across: 38, up: 3, over: 0 },
		{ depth: 68, across: 8, up: 4, over: 0 },
	];
	const all = Array.from({ length: 300 }, (_, n) =>
		pickRun("made", five, (k) => hash01(k * 67 + 3, n), 6.5),
	);

	test("the man who threw it in is the last of them up there, more often than not", () => {
		const last = all.filter((r) =>
			r.every((p, j) => j === 1 || p.depth <= r[1]!.depth),
		);
		expect(last.length / all.length).toBeGreaterThan(0.5);
	});

	test("few go over to the other side of the floor", () => {
		let over = 0;
		for (const r of all) {
			for (const j of [2, 3, 4]) {
				over += (r[j]!.across - 25) * (five[j]!.across - 25) < 0 ? 1 : 0;
			}
		}
		// (NBA men 5 ft or more off the middle: 24%.)
		expect(over / (3 * all.length)).toBeLessThan(0.35);
	});

	test("spread the width of it", () => {
		const wide = all.map((r) => {
			const ys = r.map((p) => p.across);
			return Math.max(...ys) - Math.min(...ys);
		});
		// (NBA: 35 to 38 ft by then.)
		expect(wide.reduce((a, b) => a + b, 0) / wide.length).toBeGreaterThan(32);
	});
});

test("who is to shoot a three comes up nearer to where he will", () => {
	const at = { depth: 8, across: 46 };
	const far = (man: number, told: boolean) => {
		let feet = 0;
		for (let n = 0; n < 300; n++) {
			const all = pickRun(
				"live",
				men,
				(k) => hash01(k * 67 + 3, n),
				undefined,
				undefined,
				told ? { man, clock: 16, ...at } : undefined,
			);
			feet += Math.hypot(
				all[man]!.depth - at.depth,
				all[man]!.across - at.across,
			);
		}
		return feet / 300;
	};
	for (const man of [1, 2, 3]) {
		expect(far(man, true)).toBeLessThan(far(man, false) - 2);
	}
});
