import { expect, test } from "vitest";
import { saidTouches } from "./saidTouches.ts";

// (From 10 s before the shot: he has it, then 2 at 6 s before, and 3 at 1 s.)
const touches = [
	[1, 110],
	[2, 106],
	[3, 101],
] as const;
const said = { touches, clock: 100 };

test("each has it as long before the end as in the game", () => {
	expect(saidTouches(said, { holder: 1, ender: 3, n: 100 })).toEqual([
		{ pid: 1, at: 0 },
		{ pid: 2, at: 40 },
		{ pid: 3, at: 90 },
	]);
});

test("begun late, on from the man who has it, or all of them closer together", () => {
	expect(saidTouches(said, { holder: 2, ender: 3, n: 30 })).toEqual([
		{ pid: 2, at: 0 },
		{ pid: 3, at: 20 },
	]);
	const short = saidTouches(said, { holder: 1, ender: 3, n: 30 })!;
	expect(short.map(({ pid }) => pid)).toEqual([1, 2, 3]);
	expect(short[1]!.at).toBeGreaterThanOrEqual(4);
	expect(short[2]!.at).toBeLessThanOrEqual(28);
	expect(short[2]!.at - short[1]!.at).toBeGreaterThanOrEqual(4);
});

test("thrown in to the first of them, no sooner than he can have it", () => {
	const got = saidTouches(said, { holder: 9, ender: 3, n: 105, caught: 12 })!;
	expect(got.map(({ pid }) => pid)).toEqual([9, 1, 2, 3]);
	expect(got[1]!.at).toBeGreaterThanOrEqual(12);
});

test("no time for all of them: to the man it ends with all the same, nobody passing to himself", () => {
	const many = Array.from(
		{ length: 9 },
		(_, k) => [k === 8 ? 3 : 1 + (k % 2), 104 - k / 2] as const,
	);
	const got = saidTouches(
		{ touches: many, clock: 99.8 },
		{ holder: 1, ender: 3, n: 20 },
	)!;
	expect(got.at(-1)!.pid).toBe(3);
	for (const [k, { pid, at }] of got.entries()) {
		if (k > 0) {
			expect(pid).not.toBe(got[k - 1]!.pid);
			expect(at - got[k - 1]!.at).toBeGreaterThanOrEqual(4);
		}
	}
});

test("not said of one it does not end with", () => {
	expect(saidTouches(said, { holder: 1, ender: 2, n: 100 })).toBeUndefined();
});
