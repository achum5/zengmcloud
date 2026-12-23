import { describe, expect, test } from "vitest";
import { SKIN_TONES } from "../../../../worker/util/faceCatalog.ts";
import type { CourtTimeline, Track } from "./director.ts";
import {
	heatAt,
	heatNow,
	photoOf,
	SKIN_BASE,
	SKIN_REGIONS,
	skinAlbedo,
	skinCurve,
	skinThere,
	toneThere,
} from "./skin.ts";

const rgbOf = (hex: string) => [
	Number.parseInt(hex.slice(1, 3), 16),
	Number.parseInt(hex.slice(3, 5), 16),
	Number.parseInt(hex.slice(5, 7), 16),
];
const tones = Object.values(SKIN_TONES).flat().map(rgbOf);
const lum = (c: readonly number[]) =>
	0.2126 * c[0]! + 0.7152 * c[1]! + 0.0722 * c[2]!;

describe("one skin, head to toe", () => {
	test("every tone, lit as the photo it was picked off was, is that tone again", () => {
		expect(tones.length).toBeGreaterThan(20);
		for (const t of tones) {
			const back = photoOf(skinAlbedo(t));
			for (let c = 0; c < 3; c++) {
				expect(Math.abs(back[c]! - t[c]!)).toBeLessThanOrEqual(1);
			}
		}
	});

	test("his skin's brightest keeps its color: lighter, not white", () => {
		for (const t of tones) {
			const a = skinAlbedo(t);
			// (Turned up into the lights over him: half as much light again.)
			const lit = skinCurve(a.map((x) => x * 1.5));
			const ratio = (c: readonly number[]) => c[2]! / c[0]!;
			expect(ratio(lit)).toBeCloseTo(ratio(a), 6);
			expect(Math.max(...lit)).toBeLessThanOrEqual(1);
		}
	});

	test("his palms lighter, his knuckles, elbows and knees darker - for every tone", () => {
		for (const t of tones) {
			const plain = toneThere(t, SKIN_REGIONS.plain);
			const palm = toneThere(t, SKIN_REGIONS.palm);
			expect(plain.map(Math.round)).toEqual(t);
			// (Lighter where there is any of his own dark to be less of; the
			// palest, pinker.)
			if (lum(t) < 200) {
				expect(lum(palm)).toBeGreaterThan(lum(t));
			}
			expect(palm[0]).toBeGreaterThanOrEqual(t[0]! - 3);
			for (const r of ["knuckle", "elbow", "knee"] as const) {
				expect(lum(toneThere(t, SKIN_REGIONS[r]))).toBeLessThan(lum(t));
			}
		}
		// (A dark man's palms far lighter than the backs of his hands.)
		const dark = [107, 67, 49];
		expect(lum(toneThere(dark, SKIN_REGIONS.palm))).toBeGreaterThan(
			lum(dark) * 1.5,
		);
	});

	test("the blood up in him reddens his cheeks, never lighter than skin can be", () => {
		for (const t of tones) {
			const lin = t.map((v) => (v / 255) ** 2.2);
			const cool = skinThere(lin, SKIN_REGIONS.cheek, 0);
			const hot = skinThere(lin, SKIN_REGIONS.cheek, 1);
			expect(hot[1]! / hot[0]!).toBeLessThanOrEqual(cool[1]! / cool[0]! + 1e-9);
			for (let c = 0; c < 3; c++) {
				expect(hot[c]!).toBeLessThanOrEqual(
					Math.max(lin[c]!, SKIN_BASE[c]!) + 1e-9,
				);
			}
		}
	});
});

describe("how worked up he is", () => {
	const MIN = 60_000;
	// (A possession change every 15 s of the picture's clock.)
	const poss = Array.from(
		{ length: 400 },
		(_, i) => [i * 15_000, i % 2 === 0 ? "home" : "away"] as const,
	);
	const tl = (shown: [number, boolean][], warmup = false) =>
		({
			tracks: new Map([[1, { shown } as unknown as Track]]),
			poss,
			warmup,
		}) as unknown as CourtTimeline;

	test("nothing with no part in the game, or in the warm-ups", () => {
		expect(heatAt(tl([[-Infinity, true]]), 2, 30 * MIN)).toBe(0);
		expect(heatAt(tl([[-Infinity, true]], true), 1, 30 * MIN)).toBe(0);
	});

	test("more the longer he is out there, all of it before long", () => {
		const on = tl([[-Infinity, true]]);
		const at = [0, 1, 3, 6, 10, 20, 40].map((m) => heatAt(on, 1, m * MIN));
		expect(at[0]).toBe(0);
		for (let i = 1; i < at.length; i++) {
			expect(at[i]!).toBeGreaterThanOrEqual(at[i - 1]!);
		}
		expect(at[2]!).toBeGreaterThan(0);
		expect(at[2]!).toBeLessThan(0.5);
		expect(at.at(-1)).toBe(1);
	});

	test("goes off on the bench", () => {
		const sat = tl([
			[-Infinity, true],
			[12 * MIN, false],
		]);
		const then = heatAt(sat, 1, 12 * MIN);
		const later = heatAt(sat, 1, 30 * MIN);
		expect(then).toBeGreaterThan(0.3);
		expect(later).toBeLessThan(then);
		// (And a man who comes on late comes on dry.)
		const late = tl([
			[-Infinity, false],
			[20 * MIN, true],
		]);
		expect(heatAt(late, 1, 20 * MIN)).toBe(0);
	});

	test("is each man's own for the picture, a second old at most", () => {
		const two = {
			...tl([[-Infinity, true]]),
			tracks: new Map([
				[1, { shown: [[-Infinity, true]] } as unknown as Track],
				[2, { shown: [[5 * MIN, true]] } as unknown as Track],
			]),
		} as CourtTimeline;
		for (const t of [6 * MIN, 6 * MIN + 400, 2 * MIN, 9 * MIN + 999]) {
			for (const pid of [1, 2]) {
				expect(heatNow(two, pid, t)).toBeCloseTo(heatAt(two, pid, t), 2);
			}
		}
	});
});
