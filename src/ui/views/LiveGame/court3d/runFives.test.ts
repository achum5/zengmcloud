import { expect, test } from "vitest";
import { pickRun } from "./runFives.ts";
import { hash01 } from "./stepper.ts";

const men = [
	{ depth: 84, across: 20 },
	{ depth: 80, across: 33 },
	{ depth: 72, across: 10 },
	{ depth: 86, across: 26 },
	{ depth: 88, across: 22 },
];
const runs = (from = men, s?: number) =>
	Array.from({ length: 300 }, (_, n) =>
		pickRun(from, (k) => hash01(k * 67 + 3, n), s),
	);

test("the ball at 38 ft, the mates where NBA ones were by then", () => {
	const all = runs();
	expect(runs()).toEqual(all);
	expect(new Set(all.map((s) => JSON.stringify(s))).size).toBeGreaterThan(15);
	let near = 0;
	for (const [him, ...mates] of all) {
		expect(Math.hypot(him!.depth - 5.25, him!.across - 25)).toBeGreaterThan(35);
		expect(Math.hypot(him!.depth - 5.25, him!.across - 25)).toBeLessThan(41);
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

test("the mirror of the same five goes to the mirror of the same places", () => {
	const flipped = men.map((m) => ({ ...m, across: 50 - m.across }));
	const all = runs();
	expect(
		runs(flipped).map((r) => r.map((p) => ({ ...p, across: 50 - p.across }))),
	).toEqual(all);
});
