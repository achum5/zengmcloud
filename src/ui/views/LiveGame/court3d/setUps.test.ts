import { expect, test } from "vitest";
import { pickSetUp } from "./setUps.ts";
import { hash01 } from "./stepper.ts";

const five = (bigTp: number) =>
	[25, 8, 42, 18, 32].map((across, k) => ({
		across,
		ratings: {
			hgt: [35, 42, 48, 58, 68][k]!,
			tp: k < 3 ? 55 : bigTp,
			oiq: 50,
			reb: 50,
		},
	}));
const isOut = (s: { depth: number; across: number }) =>
	s.depth < 14
		? Math.abs(s.across - 25) > 21
		: Math.hypot(s.depth - 5.25, s.across - 25) > 22.75;
const trips = (men: ReturnType<typeof five>, era: number) =>
	Array.from(
		{ length: 400 },
		(_, n) => pickSetUp(men, (k) => hash01(k * 61 + 7, n), era).spots,
	);

test("no two trips have to set up alike, and all of it on the floor", () => {
	const all = trips(five(45), 1);
	expect(new Set(all.map((s) => JSON.stringify(s))).size).toBeGreaterThan(40);
	for (const s of all.flat()) {
		expect(s.depth).toBeGreaterThan(0);
		expect(s.depth).toBeLessThanOrEqual(47);
		expect(s.across).toBeGreaterThan(0);
		expect(s.across).toBeLessThan(50);
	}
	// (Nobody left standing out by half court.)
	for (const s of all.flat()) {
		expect(Math.hypot(s.depth - 5.25, s.across - 25)).toBeLessThan(28.6);
	}
	// The same trip, the same set-up.
	expect(trips(five(45), 1)).toEqual(all);
});

test("the men are not on top of the man with it", () => {
	const near = trips(five(45), 1).map(
		([him, ...mates]) =>
			mates.filter(
				(m) => Math.hypot(m.depth - him!.depth, m.across - him!.across) < 12,
			).length,
	);
	// (NBA: two or more in 4 of 100.)
	expect(near.filter((n) => n > 1).length / near.length).toBeLessThan(0.09);
});

test("big men who shoot set up outside more", () => {
	const out = (tp: number) =>
		trips(five(tp), 1).reduce((n, s) => n + s.filter(isOut).length, 0) / 400;
	expect(out(65)).toBeGreaterThan(out(20) + 0.4);
});
