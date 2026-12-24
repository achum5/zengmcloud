import { expect, test } from "vitest";
import { hash01 } from "./stepper.ts";
import { pickThrowIn } from "./throwIns.ts";

const men = [
	{ depth: 28, across: 14 },
	{ depth: 22, across: 40 },
	{ depth: 12, across: 8 },
	{ depth: 10, across: 30 },
];
const sets = (end: boolean, line: number, gets?: (typeof men)[number]) =>
	Array.from({ length: 300 }, (_, n) =>
		pickThrowIn(end, line, men, (k) => hash01(k * 61 + 5, n), 1, gets),
	);
const off = (a: (typeof men)[number], b: (typeof men)[number]) =>
	Math.hypot(a.depth - b.depth, a.across - b.across);

test("four men on the floor, the same ones for the same trip, not always alike", () => {
	for (const end of [false, true]) {
		const all = sets(end, 22);
		expect(sets(end, 22)).toEqual(all);
		expect(new Set(all.map((s) => JSON.stringify(s))).size).toBeGreaterThan(8);
		for (const s of all) {
			expect(s).toHaveLength(4);
			for (const p of s) {
				expect(p.depth).toBeGreaterThan(0);
				expect(p.depth).toBeLessThan(47);
				expect(p.across).toBeGreaterThan(0);
				expect(p.across).toBeLessThan(50);
			}
		}
	}
});

test("he comes out for it, the others clear of him", () => {
	const all = sets(false, 22);
	const deep = all.map((s) => s[0]!.depth).sort((a, b) => a - b);
	expect(deep[150]).toBeGreaterThan(22);
	// (NBA: another mate that near on 21 in 100.)
	const near = all.filter((s) => s.slice(1).some((p) => off(p, s[0]!) < 12));
	expect(near.length / all.length).toBeLessThan(0.35);
});

test("the catch settled, the five are ones who caught it about there", () => {
	const gets = { depth: 33, across: 9 };
	const mean = (all: ReturnType<typeof sets>) =>
		all.reduce((sum, s) => sum + off(s[0]!, gets), 0) / all.length;
	expect(mean(sets(false, 22, gets))).toBeLessThan(6);
	expect(mean(sets(false, 22, gets))).toBeLessThan(mean(sets(false, 22)));
});
