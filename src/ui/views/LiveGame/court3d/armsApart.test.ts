import { expect, test } from "vitest";
import { type ArmHere, armsApart } from "./armsApart.ts";
import type { Pt3 } from "./geometry.ts";

// TWO MEN'S ARMS, OFF EACH OTHER (see armsApart.ts).
const p = (x: number, y: number, z: number): Pt3 => ({ x, y, z });
// (Straight out along x at a height, or across it along y.)
const along = (z: number, y = 0, free = 1): ArmHere => ({
	at: [p(-1.2, y, z), p(-0.1, y, z), p(0.8, y, z), p(1.5, y, z)],
	size: 1,
	free,
	by: [0, 0, 0, 0, 0, 0],
});
const across = (z: number, x = 0.4, free = 1): ArmHere => ({
	at: [p(x, -1.6, z), p(x, -0.5, z), p(x, 0.4, z), p(x, 1.1, z)],
	size: 1,
	free,
	by: [0, 0, 0, 0, 0, 0],
});

test("two arms nowhere near each other stay as they are", () => {
	const a = along(4);
	const b = across(4.5);
	armsApart(a, b);
	expect([...a.by, ...b.by].every((x) => x === 0)).toBe(true);
});

test("an arm lying in another: each gives, one up and one down", () => {
	const a = along(4.17);
	const b = across(4);
	armsApart(a, b);
	expect(a.by[2]! + a.by[5]!).toBeGreaterThan(0.02);
	expect(b.by[2]! + b.by[5]!).toBeLessThan(-0.02);
	// (Straight up and down, off each other.)
	for (const by of [a.by, b.by]) {
		expect(Math.hypot(by[0]!, by[1]!, by[3]!, by[4]!)).toBeLessThan(1e-9);
	}
});

test("a hand on the ball stays on it: the other arm goes", () => {
	const a = along(4.13, 0, 0);
	const b = across(4, 1.1);
	armsApart(a, b);
	expect(a.by.slice(3)).toEqual([0, 0, 0]);
	expect(b.by[2]! + b.by[5]!).toBeLessThan(-0.02);
});

test("an arm going right through another: never thrown over to its other side", () => {
	let was: number[] | undefined;
	let most = 0;
	for (let z = 4.5; z > 3.5; z -= 0.01) {
		const a = along(z);
		const b = across(4);
		armsApart(a, b);
		const now = [...a.by, ...b.by];
		if (was) {
			for (const [i, x] of now.entries()) {
				most = Math.max(most, Math.abs(x - was[i]!));
			}
		}
		was = now;
	}
	// (Feet, for a hundredth of a foot gone.)
	expect(most).toBeLessThan(0.02);
});
