import { expect, test } from "vitest";
import { shotCatchLog } from "./shotCatch.ts";

test("a dribble or two before a three: caught a way off, not on the spot", () => {
	const at = (off: number) => shotCatchLog(true, 1.6, off, 25, 25);
	expect(at(6)).toBeGreaterThan(at(0) + 1);
	// (Nor farther off than he comes in the time.)
	expect(at(40)).toBeLessThan(at(6) - 5);
});

test("the longer before the shot, the farther off he may be", () => {
	const at = (left: number) => shotCatchLog(true, left, 16, 28, 25);
	expect(at(2)).toBeGreaterThan(at(0.8) + 2);
});

test("for a two, across to his spot more than straight in to it", () => {
	const at = (r: number) => shotCatchLog(false, 1.6, 8, r, 16);
	expect(at(18)).toBeGreaterThan(at(24) + 1);
});

test("not from in by the rim, to shoot it from the arc", () => {
	expect(shotCatchLog(true, 2, 14, 10, 24)).toBeLessThan(
		shotCatchLog(true, 2, 14, 22, 24) - 3,
	);
	// (From in there to a shot from in there he may.)
	expect(shotCatchLog(false, 2, 4, 10, 12)).toBeGreaterThan(-3);
});
