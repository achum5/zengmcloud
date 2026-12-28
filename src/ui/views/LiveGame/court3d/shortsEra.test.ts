import { describe, expect, test } from "vitest";
import { hemFor } from "./figure.ts";
import {
	HEM_TODAY,
	SHORTS_HEM,
	SHORTS_LAG,
	shortsFlareFor,
	shortsHemFor,
	shortsHemOf,
	shortsPrintUp,
	shortsWorn,
} from "./shortsEra.ts";

// HIS SEASON'S SHORTS (see shortsEra.ts).
describe("shorts by season", () => {
	test("today's now and with no season", () => {
		expect(shortsHemFor(2026)).toBe(HEM_TODAY);
		expect(shortsHemFor(undefined)).toBe(HEM_TODAY);
		expect(shortsFlareFor(HEM_TODAY)).toBe(1);
	});

	test("short in the eighties, to the knee in the two-thousands", () => {
		expect(shortsHemFor(1985)).toBeLessThan(0.5);
		expect(shortsHemFor(1957)).toBeGreaterThan(shortsHemFor(1985));
		expect(shortsHemFor(2005)).toBeGreaterThan(HEM_TODAY);
		expect(shortsFlareFor(shortsHemFor(1985))).toBeLessThan(1);
		expect(shortsFlareFor(shortsHemFor(2005))).toBeGreaterThan(1);
	});

	test("one season to the next, never a jump", () => {
		for (let y = 1946; y < 2030; y++) {
			expect(
				Math.abs(shortsHemFor(y + 1) - shortsHemFor(y)),
			).toBeLessThanOrEqual(0.06);
		}
	});
});

// HIS OWN SHORTS: ahead of the fashion or behind it, or as picked.
describe("a player's own shorts", () => {
	const hems = (season: number) => {
		const seen = new Map<number, number>();
		for (let pid = 0; pid < 2000; pid++) {
			const hem = hemFor(pid, { season });
			seen.set(hem, (seen.get(hem) ?? 0) + 1);
		}
		return seen;
	};

	test("everybody's the same while the length stood still", () => {
		for (const season of [1980, 2004, 2026]) {
			expect([...hems(season).keys()]).toEqual([
				Math.round(shortsHemFor(season) * 100) / 100,
			]);
		}
	});

	test("some ahead of the change and some behind it, most with it", () => {
		const SHARES = SHORTS_LAG.reduce((sum, [, share]) => sum + share, 0);
		expect(SHARES).toBeCloseTo(1, 6);
		// The late eighties, as the shorts came down: a few already in the
		// longer ones of the nineties, a few still in the short ones.
		const seen = hems(1989);
		expect(seen.size).toBeGreaterThanOrEqual(3);
		expect(seen.size).toBeLessThanOrEqual(SHORTS_LAG.length);
		const season = Math.round(shortsHemFor(1989) * 100) / 100;
		expect((seen.get(season) ?? 0) / 2000).toBeGreaterThan(0.45);
		expect(Math.max(...seen.keys())).toBeGreaterThan(season);
		expect(Math.min(...seen.keys())).toBeLessThan(season);
		// Never shorter or longer than anybody's ever were.
		for (const hem of seen.keys()) {
			expect(hem).toBeGreaterThanOrEqual(SHORTS_HEM.short);
			expect(hem).toBeLessThanOrEqual(SHORTS_HEM.knee);
		}
	});

	test("the same man ahead of it all his career", () => {
		for (let pid = 0; pid < 200; pid++) {
			const r = (pid * 0.37) % 1;
			const a = shortsHemOf(r, 1988);
			const b = shortsHemOf(r, 1992);
			// (Longer each year through the change.)
			expect(b).toBeGreaterThanOrEqual(a);
		}
	});

	test("a pick wins, then the real man's, then his own", () => {
		expect(hemFor(7, { season: 1985, picks: { shorts: "knee" } })).toBe(
			SHORTS_HEM.knee,
		);
		expect(
			hemFor(7, {
				season: 2003,
				picks: { shorts: "above" },
				real: { shorts: "short" },
			}),
		).toBe(SHORTS_HEM.above);
		expect(hemFor(7, { season: 2003, real: { shorts: "short" } })).toBe(
			SHORTS_HEM.short,
		);
		expect(hemFor(7, { season: 2003, picks: {} })).toBe(
			shortsHemOf(Number.NaN, 2003),
		);
	});

	test("a length nobody wore that season is said to be", () => {
		expect(shortsWorn("short", 1985)).toBe(true);
		expect(shortsWorn("knee", 1985)).toBe(false);
		expect(shortsWorn("mid", 1989)).toBe(true);
		expect(shortsWorn("knee", 2005)).toBe(true);
		expect(shortsWorn("short", 2005)).toBe(false);
		expect(shortsWorn("above", 2026)).toBe(true);
		expect(shortsWorn("mid", 2026)).toBe(false);
		expect(shortsWorn("above", undefined)).toBe(true);
	});
});

// ONE PICTURE ON SHORTS OF ANY LENGTH (see shortsPrintUp).
describe("what is printed on them", () => {
	const LENGTHS = [0.625, 0.7, 0.85, 1, 1.107];

	test("today's as they are", () => {
		for (let up = 0; up <= 1; up += 0.05) {
			expect(shortsPrintUp(up, 1)).toBeCloseTo(up, 9);
		}
	});

	test("all of it, by their hem and round his waist as big as on any", () => {
		for (const length of LENGTHS) {
			expect(shortsPrintUp(0, length)).toBe(0);
			expect(shortsPrintUp(length, length)).toBeCloseTo(1, 9);
			expect(shortsPrintUp(0.3, length)).toBeCloseTo(0.3, 9);
			expect(shortsPrintUp(length - 0.05, length)).toBeCloseTo(0.95, 9);
			let last = 0;
			for (let k = 1; k <= 200; k++) {
				const at = shortsPrintUp((length * k) / 200, length);
				// (Never back on itself, nor a jump.)
				expect(at).toBeGreaterThan(last);
				expect(at - last).toBeLessThan((4.6 * length) / 200);
				last = at;
			}
		}
	});
});
