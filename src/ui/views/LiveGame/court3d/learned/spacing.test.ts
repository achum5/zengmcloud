import { expect, test } from "vitest";
import {
	cellPlaces,
	deeper,
	FORM_PLACE,
	isOut,
	outMore,
	PLACE_OUT,
	placeAt,
	standsOut,
	stepBack,
} from "./spacing.ts";

const man = (hgt: number, tp: number) => ({ hgt, tp, oiq: 50, reb: 50 });

test("every place on the floor has what it is worth, and is out or it isn't", () => {
	for (const kind of FORM_PLACE) {
		expect(kind.length).toBe(PLACE_OUT.length);
	}
	const r = (x: number, y: number) => Math.hypot(x - 5.25, y);
	const out = (x: number, y: number) => PLACE_OUT[placeAt(x, y, r(x, y))];
	expect(out(3, 22)).toBe(true); // a corner
	expect(out(29, 2)).toBe(true); // the top
	expect(out(23, 17)).toBe(true); // a wing
	expect(out(3, 9)).toBe(false); // the block
	expect(out(19, 6)).toBe(false); // the elbow
	const at = cellPlaces(12 * 13, 13, 4);
	expect(at.length).toBe(12 * 13);
	expect(Math.max(...at)).toBeLessThan(PLACE_OUT.length);
});

test("a big man who shoots threes stands out, more the more his league does", () => {
	expect(standsOut(man(70, 65))!).toBeGreaterThan(standsOut(man(70, 25))! + 1);
	expect(standsOut(man(70, 65), 1)!).toBeGreaterThan(
		standsOut(man(70, 65), 0.476)!,
	);
	expect(outMore(man(65, 60), 1)).toBeGreaterThan(outMore(man(65, 60), 0.744));
	expect(outMore(undefined)).toBe(0);
});

test("the men out there a step back today, as they were in 2015-16 then", () => {
	expect(deeper(0.744)).toBeCloseTo(0, 9);
	expect(deeper(1)).toBeGreaterThan(0.4);
	expect(deeper(0.476)).toBeLessThan(0);
	const [x, y] = stepBack(29, 27, 0.5);
	expect(Math.hypot(x - 5.25, y - 25)).toBeCloseTo(
		Math.hypot(29 - 5.25, 2) + 0.5,
		6,
	);
	// (Nobody in the corner - no room - nor inside.)
	expect(stepBack(3, 47, 0.5)).toEqual([3, 47]);
	expect(stepBack(12, 20, 0.5)).toEqual([12, 20]);
	expect(isOut(3, 22, 22.1)).toBe(true);
});
