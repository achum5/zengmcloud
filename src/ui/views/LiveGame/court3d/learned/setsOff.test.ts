// A man goes nowhere with it in his hands: where the engine has him on his way
// from where he gathered it, he puts it on the floor as he sets off.
import { expect, test } from "vitest";
import { setsOffAt } from "./inGame.ts";

// One man, a tenth of a second at a time, at these paces (ft/s) along x.
const going = (paces: number[]): number[][] => {
	let x = 40;
	return [[x, 25], ...paces.map((v) => [(x -= v / 10), 25])];
};
const at = (paces: number[], stood = true) =>
	setsOffAt(going(paces), 0, 0, paces.length, stood, 78);
const of = (n: number, v: number) => Array.from({ length: n }, () => v);

test("stood with it, then off: bounced as he goes, not once he is far away", () => {
	// (Stood a second, then on his way at 13 ft/s, to a foul 26 ft on.)
	expect(at([...of(10, 0), ...of(20, 13)])).toBe(11);
	// (Caught on the walk and on with it: his gather first.)
	const on = at(of(30, 9), false);
	expect(on).toBeGreaterThan(1);
	expect(on).toBeLessThan(15);
});

test("a man who stays on his pivot foot holds it", () => {
	expect(at(of(30, 0))).toBe(Infinity);
	expect(at([...of(8, 3), ...of(8, -3), ...of(8, 3)])).toBe(Infinity);
	// (Stepping into his pass: no time to bounce it.)
	expect(at([...of(20, 0), ...of(3, 14)])).toBe(Infinity);
});
