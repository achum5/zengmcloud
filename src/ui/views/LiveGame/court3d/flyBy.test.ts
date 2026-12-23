import { expect, test } from "vitest";
import { FLY_BY_TILL, flyBy } from "./flyBy.ts";
import { onFloor, runAt, shotFrame } from "./learned/closeRuns.ts";

const RIM = { x: 5.25, y: 25 };
const S = { x: 28, y: 32 };
const R = 5000;
const far = (a: { x: number; y: number }, b: { x: number; y: number }) =>
	Math.hypot(a.x - b.x, a.y - b.y);

// (Out at him from the rim's side, that far off and that fast.)
const from = (off: number, pace: number, aside: number) => {
	const d = far(S, RIM);
	const u = { x: (S.x - RIM.x) / d, y: (S.y - RIM.y) / d };
	return {
		P: {
			x: S.x - u.x * off - u.y * aside,
			y: S.y - u.y * off + u.x * aside,
		},
		V: { x: u.x * pace, y: u.y * pace },
		u,
	};
};

test("on from where he was, going as he was, and never up against the shooter", () => {
	for (const [off, pace, aside] of [
		[5, 10, 1],
		[7, 13, -1],
		[4, 5, 1],
		[8, 8, 0.5],
	] as const) {
		const { P, V } = from(off, pace, aside);
		for (let k = 0; k < 8; k++) {
			const way = flyBy(S, RIM, k % 2 === 0, R, P, V, () => S, (k + 0.5) / 8);
			if (!way) {
				continue;
			}
			expect(far(way(R), P)).toBeLessThan(0.05);
			const q = way(R + 50);
			expect(
				Math.hypot((q.x - P.x) / 0.05 - V.x, (q.y - P.y) / 0.05 - V.y),
			).toBeLessThan(3);
			for (let t = 0; t <= FLY_BY_TILL; t += 50) {
				if (t <= 1600) {
					expect(far(way(R + t), S)).toBeGreaterThan(1.6);
				}
			}
			// (Not left stood on him once he is down.)
			expect(far(way(R + 1200), S)).toBeGreaterThan(2.3);
		}
	}
});

test("coming hard he goes by the shooter more often than not; coming slow, a good deal less", () => {
	const past = (off: number, pace: number) => {
		let n = 0;
		for (let k = 0; k < 20; k++) {
			const { P, V, u } = from(off, pace, k % 2 === 0 ? 1.5 : -1.5);
			const way = flyBy(S, RIM, k % 3 === 0, R, P, V, () => S, (k + 0.5) / 20);
			let on = -Infinity;
			for (let t = 0; way && t <= 1300; t += 50) {
				const q = way(R + t);
				on = Math.max(on, (q.x - S.x) * u.x + (q.y - S.y) * u.y);
			}
			n += on > 1 ? 1 : 0;
		}
		return n / 20;
	};
	const hard = past(6, 12);
	expect(hard).toBeGreaterThan(0.5);
	expect(past(6, 4)).toBeLessThan(hard - 0.2);
});

test("on a run out at him already, he goes on with that one - unless it goes through the shooter", () => {
	const F = shotFrame(S, RIM, { x: 47, y: 25 });
	let on = 0;
	let near = 0;
	for (let i = 0; i < 640; i++) {
		const at = (t: number) => onFloor(F, runAt(i, t, { x: 0, y: 0 }));
		const P = at(0);
		const a = at(-50);
		const b = at(50);
		const V = { x: (b.x - a.x) / 0.1, y: (b.y - a.y) / 0.1 };
		if (far(P, S) > 9) {
			continue;
		}
		near += 1;
		const way = flyBy(S, RIM, true, R, P, V, () => S, 0.5, i);
		let off = 0;
		for (let t = 0; way && t <= FLY_BY_TILL; t += 100) {
			off = Math.max(off, far(way(R + t), at(t)));
			if (t <= 1600) {
				expect(far(way(R + t), S)).toBeGreaterThan(
					Math.min(1.6, far(P, S) - 0.2),
				);
			}
		}
		on += way && off < 3 ? 1 : 0;
	}
	expect(near).toBeGreaterThan(300);
	expect(on / near).toBeGreaterThan(0.8);
});
