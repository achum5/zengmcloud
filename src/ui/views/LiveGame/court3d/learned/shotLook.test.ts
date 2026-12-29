import { expect, test } from "vitest";
import { rngOf } from "./engine.ts";
import { lookPlace, ORDINARY_SHOT, shotLook, toTheLook } from "./shotLook.ts";

const N = 4000;
const meanOf = (
	place: 0 | 1 | 2 | 3,
	made: boolean,
	rated: number,
	of: "ease" | "off",
): number => {
	const rng = rngOf(7 + place);
	let sum = 0;
	for (let k = 0; k < N; k++) {
		sum += shotLook(place, made, rated, rng)[of];
	}
	return sum / N;
};

// (NBA shots of 71 games of 2026-27: how much easier than most the ones that
// went in were, and the ones that did not, in spreads.)
test("what goes in is as much the easier look as in the NBA", () => {
	const nba = [
		[0.3, -0.69],
		[0.27, -0.26],
		[0.19, -0.14],
		[0.13, -0.08],
	] as const;
	for (const place of [0, 1, 2, 3] as const) {
		expect(
			Math.abs(
				meanOf(place, true, ORDINARY_SHOT[place], "ease") - nba[place][0],
			),
		).toBeLessThan(0.12);
		expect(
			Math.abs(
				meanOf(place, false, ORDINARY_SHOT[place], "ease") - nba[place][1],
			),
		).toBeLessThan(0.12);
	}
});

test("nobody near a finisher who scores more often than one who misses", () => {
	expect(meanOf(0, true, 50, "off")).toBeGreaterThan(
		meanOf(0, false, 50, "off") + 0.6,
	);
});

test("a better shooter makes the harder ones", () => {
	for (const place of [0, 1, 2, 3] as const) {
		expect(meanOf(place, true, 85, "ease")).toBeLessThan(
			meanOf(place, true, 25, "ease"),
		);
	}
});

test("a sharp shooter gets less room for his threes, in or out", () => {
	for (const made of [true, false]) {
		expect(meanOf(3, made, 85, "off")).toBeLessThan(
			meanOf(3, made, 25, "off") - 0.5,
		);
	}
});

test("where it is taken", () => {
	expect(lookPlace(true, 23)).toBe(3);
	expect(lookPlace(false, 2)).toBe(0);
	expect(lookPlace(false, 6)).toBe(1);
	expect(lookPlace(false, 16)).toBe(2);
});

test("his man comes in to it or stays short of it, and nobody backs away", () => {
	// (From 3 ft off with a second left: standing, or coming at 2 ft/s.)
	const go = (off: number, v: number, his: boolean, give = 0) =>
		toTheLook(off, 3, 0, v, 0, 10, his, give, 5)[0];
	expect(go(1, 0, true)).toBeCloseTo(-2);
	expect(go(1, 0, false)).toBe(0);
	expect(go(5, 0, true)).toBeCloseTo(0);
	expect(go(5, -2, true)).toBeCloseTo(2);
	expect(go(5, -2, false)).toBeCloseTo(2);
	expect(go(5, 0, true, 3)).toBeCloseTo(2);
	expect(toTheLook(20, 9, 0, -9, 0, 4, true, 0, 5)[0]).toBe(5);
});
