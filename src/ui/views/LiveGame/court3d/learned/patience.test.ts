import { describe, expect, test } from "vitest";
import { ownHoldLogs, ownKeep } from "./ownTouch.ts";
import {
	atRate,
	keepMore,
	nextToStarters,
	passRate,
	patienceOf,
	shotRate,
	stillHas,
} from "./patience.ts";

const KEYS = ["hgt", "spd", "tp", "drb", "pss"];
const SD = [12, 11, 12, 9, 11];
// (Ratings so many spreads over the league's, a 1 for a man who has his.)
const POINT = [-1.5, 1.5, 0.3, 1.8, 2, 1];
const BIG = [1.8, -1.2, -0.5, -1.4, -1.2, 1];
const MAN = [0, 0, 0, 0, 0, 1];
const five = (...men: number[][]) => men.flat();
const of = (men: number[][]) =>
	patienceOf(five(...men), [0, 1, 2, 3, 4], KEYS, SD);
// (The mean time of what `logs` says, a bin each.)
const mean = (logs: ArrayLike<number>) => {
	const p = Array.from(logs, Math.exp);
	const all = p.reduce((a, b) => a + b, 0);
	return p.reduce((a, b, i) => a + b * i, 0) / all;
};

describe("how patient a man is with the ball", () => {
	test("the man who runs the team keeps it, the big man gives it up", () => {
		const [p, , , , b] = of([POINT, MAN, MAN, MAN, BIG]);
		expect(p).toBeGreaterThan(0.2);
		expect(b).toBeLessThan(-0.2);
	});
	test("next to his mates: five alike are all the ordinary man", () => {
		const alike = of([POINT, POINT, POINT, POINT, POINT]);
		for (const p of alike) {
			expect(p).toBeCloseTo(of([MAN, MAN, MAN, MAN, MAN])[0]!);
			expect(Math.abs(p)).toBeLessThan(0.1);
		}
	});
	test("the man who has it first is next to the usual starter", () => {
		const [p, m] = of([POINT, MAN, MAN, MAN, BIG]);
		expect(nextToStarters(p!)).toBeLessThan(p!);
		expect(nextToStarters(m!)).toBeLessThan(0);
		expect(nextToStarters(0)).toBe(0);
	});
	test("nobody known, nobody told apart", () => {
		expect(of([POINT, MAN, MAN, MAN, [0, 0, 0, 0, 0, 0]])).toEqual([
			0, 0, 0, 0, 0,
		]);
	});
});

describe("how long he keeps it", () => {
	test("the ordinary man's timing is left as it is", () => {
		const d = Float32Array.from([-1, -0.5, 0, -0.5, -2]);
		const was = Array.from(d);
		atRate(d, passRate(0, false));
		expect(Array.from(d)).toEqual(was);
	});
	test("a patient man's pass comes later, a hurried one's sooner", () => {
		const at = (p: number) => {
			const d = Float64Array.from({ length: 40 }, (_, b) => -0.1 * b);
			atRate(d, passRate(p, false));
			return mean(d);
		};
		expect(at(0.4)).toBeGreaterThan(at(0) * 1.2);
		expect(at(-0.4)).toBeLessThan(at(0) / 1.2);
	});
	test("no bin comes out of it broken, however small", () => {
		const d = Float64Array.from([-Infinity, 0, -80, -Infinity]);
		atRate(d, 0.6);
		expect(d.some(Number.isNaN)).toBe(false);
		expect(d[1]).toBeGreaterThan(d[2]!);
		const none = new Float64Array(3).fill(-Infinity);
		atRate(none, 0.6);
		expect(Array.from(none)).toEqual([-Infinity, -Infinity, -Infinity]);
		expect(stillHas(0, 0.5)).toBe(0);
		expect(stillHas(1, 0.5)).toBe(1);
	});
	test("and so does his own shot off his own touch", () => {
		const at = (p: number) => {
			const out = new Float64Array(100);
			ownHoldLogs(false, 2, 14, 0, out, false, shotRate(p, "miss", 2));
			return mean(out);
		};
		expect(at(0.3)).toBeGreaterThan(at(0) * 1.2);
		expect(at(-0.3)).toBeLessThan(at(0) / 1.1);
	});
	test("a man who only shoots it has it thrown to him, one who runs the team keeps it", () => {
		const keeps = (p: number, corner = false) =>
			ownKeep(false, 6, keepMore(nextToStarters(p), "miss"), true, corner);
		expect(keeps(0.35)).toBeGreaterThan(0.3);
		expect(keeps(-0.2)).toBeLessThan(0.1);
		expect(keeps(0.35, true)).toBeLessThan(keeps(0.35) / 2);
		// (A basket he made himself, at least as often.)
		expect(ownKeep(true, 6)).toBeGreaterThan(ownKeep(false, 6));
	});
});
