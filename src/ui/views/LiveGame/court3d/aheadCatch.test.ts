import { expect, test } from "vitest";
import { type AheadKind, aheadCatch } from "./aheadCatch.ts";

const DRAWS = Array.from({ length: 400 }, (_, i) => (i + 0.5) / 400);
const KINDS: AheadKind[] = ["rim", "mid", "three"];
const median = (list: number[]) =>
	list.toSorted((a, b) => a - b)[Math.floor(list.length / 2)]!;
// (The ball that far from the rim by when it would be thrown.)
const by = (kind: AheadKind, ball: number) =>
	DRAWS.map((u) => aheadCatch(kind, u, (c) => ball - c.from));

test("with time for it, he pushes it in first: half from under 26 ft, one in four from over 40", () => {
	const all = KINDS.flatMap((kind) => by(kind, 0));
	expect(median(all.map((c) => c.from))).toBeLessThan(26);
	const far = by("rim", 0).filter((c) => c.from > 40).length / DRAWS.length;
	expect(far).toBeGreaterThan(0.18);
	expect(far).toBeLessThan(0.32);
});

test("no nearer than he can have brought it by then", () => {
	for (const kind of KINDS) {
		for (const c of by(kind, 50)) {
			expect(c.from).toBeGreaterThanOrEqual(47);
		}
		// (Farther back than any of theirs: thrown from the farthest.)
		expect(by(kind, 85).every((c) => c.from > 65)).toBe(true);
	}
});

test("the farther back it is thrown from, the farther out he catches it", () => {
	const far = median(by("rim", 45).map((c) => c.out));
	const all = median(by("rim", 0).map((c) => c.out));
	expect(far).toBeGreaterThan(all + 6);
});

test("never farther off the middle than he is out", () => {
	for (const c of KINDS.flatMap((kind) => by(kind, 0))) {
		expect(c.wide).toBeLessThanOrEqual(c.out);
	}
});
