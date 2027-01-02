// The move his path calls for (dribbleMoves.ts calledFor).
import { expect, test } from "vitest";
import {
	ballFrom,
	calledFor,
	SPIN_ROUND,
	spinTurned,
} from "./dribbleMoves.ts";

const draws = Array.from({ length: 100 }, (_, k) => (k + 0.5) / 100);
const share = (
	what: "spin" | "snatch",
	cut: Parameters<typeof calledFor>[0],
	far = 3,
	side = 1,
	handle = 0.7,
) =>
	draws.filter((u) => calledFor(cut, far, side, handle, u) === what).length /
	draws.length;

test("cut off on the ball's side and off the other way, he spins at times", () => {
	const cut = { into: [8, 5], across: [4, -4], on: 7 } as const;
	const of = (over: Partial<Parameters<typeof calledFor>[0]>) => ({
		on: cut.on,
		into: [...cut.into] as [number, number],
		across: [...cut.across] as [number, number],
		...over,
	});
	expect(share("spin", of({}))).toBeGreaterThan(0.1);
	expect(share("spin", of({}))).toBeLessThan(0.6);
	// (Not with nobody there, his man over on the other side, no way on to the
	// rim, or no handle to do it.)
	expect(share("spin", of({}), 9)).toBe(0);
	expect(share("spin", of({}), 3, -2)).toBe(0);
	expect(share("spin", of({ on: 0 }))).toBe(0);
	expect(share("spin", of({}), 3, 1, 0.05)).toBeLessThan(0.1);
	// (Nor off a dead run.)
	expect(share("spin", of({ into: [18, 9] }))).toBe(0);
});

test("right round no quicker than a real man gets round", () => {
	let most = 0;
	for (let ms = 0; ms < SPIN_ROUND; ms += 20) {
		const by =
			spinTurned(Math.min(1, (ms + 20) / SPIN_ROUND)) -
			spinTurned(ms / SPIN_ROUND);
		expect(by).toBeGreaterThan(0);
		most = Math.max(most, (by * 360) / 0.02);
	}
	// (Degrees a second: 700 to 920 at the quickest, off film.)
	expect(most).toBeGreaterThan(700);
	expect(most).toBeLessThan(920);
	expect(spinTurned(1)).toBe(1);
});

test("in at his man and back out off him, he snatches it back", () => {
	const back = {
		into: [6, -5] as [number, number],
		across: [0, 0] as [number, number],
		on: -4,
	};
	expect(share("snatch", back)).toBeGreaterThan(0.5);
	expect(share("snatch", back, 9)).toBe(0);
	expect(share("snatch", { ...back, into: [6, 3] })).toBe(0);
	// (Nor over to the side his man is on.)
	expect(share("snatch", back, 3, -2)).toBe(0);
});

test("the nearer his man, the further back off him he has the ball", () => {
	// (SportVU, the middle of each: alone; a man in front of him 2.5 ft off
	// stood; and over on one side of him, at a run.)
	expect(ballFrom(Infinity, 0, 5).ahead).toBeCloseTo(0.61);
	expect(ballFrom(2.5, 1, 1).ahead).toBeLessThan(-1.2);
	expect(Math.abs(ballFrom(2.5, 0.1, 14).ahead)).toBeLessThan(0.3);
	expect(ballFrom(2.5, 0.1, 14).side).toBeGreaterThan(1.5);
	for (const front of [0, 1]) {
		for (const pace of [0, 6, 15]) {
			let last = -Infinity;
			for (const far of [2, 3, 5, 8, 12, 30]) {
				const { ahead } = ballFrom(far, front, pace);
				expect(ahead).toBeGreaterThan(last);
				last = ahead;
			}
		}
	}
});
