import { describe, expect, test } from "vitest";
import { capLods, type HelmetItem } from "./helmetCap.ts";

// Faces a helmet draws at its three levels (finest first), from helmet.data.ts.
const FACES = [6800, 2365, 648] as const;
const item = (px: number): HelmetItem => ({
	px,
	at: px > 30 ? 0 : px > 11 ? 1 : 2,
	faces: FACES,
});
const sum = (items: readonly HelmetItem[], li: readonly number[]) =>
	li.reduce((s, l, i) => s + items[i]!.faces[l]!, 0);

describe("helmet face cap on a phone", () => {
	test("off the phone (no cap) every helmet keeps the level its size asks for", () => {
		const items = [item(220), item(40), item(8)];
		expect(capLods(items, Infinity)).toEqual(items.map((it) => it.at));
	});

	test("a crowded goal-line pile is brought under the budget", () => {
		const items = Array.from({ length: 12 }, () => item(40)); // 12 x 6800 = 81,600
		const li = capLods(items, 30_000);
		expect(sum(items, li)).toBeLessThanOrEqual(30_000);
		// a helmet is only ever stepped coarser than where its size put it
		for (const [i, l] of li.entries()) {
			expect(l).toBeGreaterThanOrEqual(items[i]!.at);
		}
	});

	test("the close hero keeps its detail; the smaller ones shed first", () => {
		const hero = item(220); // big on screen: low faces-per-area
		const near = Array.from({ length: 9 }, () => item(35)); // smaller, same start level
		const items = [hero, ...near];
		const li = capLods(items, 30_000);
		expect(sum(items, li)).toBeLessThanOrEqual(30_000);
		expect(li[0]).toBe(0); // hero untouched
		expect(li.slice(1).some((l) => l > 0)).toBe(true); // others stepped
	});

	test("already at the coarsest and still over: it returns, never hangs", () => {
		const items = Array.from({ length: 60 }, () => item(8)); // all level 2, 38,880
		const li = capLods(items, 30_000);
		expect(li.every((l) => l === 2)).toBe(true);
	});
});
