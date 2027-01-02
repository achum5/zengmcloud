import type { FootStep } from "./footsteps.ts";
import { nearestRoom } from "./legRoom.ts";

// NO TWO MEN'S SHOES ON THE SAME SPOT. Each man's steps are planned after those
// of the men before him, finding room beside their legs as he goes (see
// footsteps.ts ROOM BESIDE THE NEXT MAN) - but the first of two knows nothing of
// the second's, and coming down out of a jump, or on his shot, nobody looks: he
// came down on a foot that had been there all along, and the two shoes stood
// in each other till one of them left.
//
// So, once every man's steps are known, they are gone through as they come down:
// a foot coming down where another man's is goes beside it instead, the nearest
// there is room - and stays there till it comes up again, as any step does.
// Nothing of when he steps changes, nor of where he goes.

// (A shoe: half as wide as it is, and how long from his ankle to the toes of it
// but for that, against how tall he is.)
const HALF_WIDE = 0.0184;
const TO_TOES = 0.0945;
// (With this much air between the two, feet.)
const AIR = 0.03;
// (No further off than this, feet; so far off weighs as much as that much in.)
const MOST = 0.55;
const OFF = 0.8;
const IN = 0.05;
const LOOK = [0.2, 0.1, 0.05, 0.025];
// (Come up, its toes are still there this long, ms.)
const LEAVES = 150;

export type HisSteps = {
	// How tall he is, feet.
	height: number;
	// Each foot's steps, one after the other - and when he is off them: up in his
	// jump, or in a move of his own.
	steps: readonly FootStep[];
	till: number;
};
type Down = {
	s: FootStep;
	who: number;
	till: number;
	half: number;
	// (Along it, as long as it is.)
	ux: number;
	uy: number;
};

// How near two sticks lying on the floor come, squared: from (x, y) on by u, and
// from (0, 0) on by v.
const apart2 = (
	x: number,
	y: number,
	ux: number,
	uy: number,
	vx: number,
	vy: number,
): number => {
	const uu = ux * ux + uy * uy;
	const vv = vx * vx + vy * vy;
	const uv = ux * vx + uy * vy;
	const uw = ux * x + uy * y;
	const vw = vx * x + vy * y;
	const den = uu * vv - uv * uv;
	let s = den > 1e-9 ? (uv * vw - uw * vv) / den : 0.5;
	s = s < 0 ? 0 : s > 1 ? 1 : s;
	let t = (uv * s + vw) / vv;
	if (t < 0 || t > 1) {
		t = t < 0 ? 0 : 1;
		s = (uv * t - uw) / uu;
		s = s < 0 ? 0 : s > 1 ? 1 : s;
	}
	const dx = x + ux * s - vx * t;
	const dy = y + uy * s - vy * t;
	return dx * dx + dy * dy;
};
// How far one shoe is in the other (feet; less than none, that far off it), the
// first of them (dx, dy) from where it is.
const inIt = (a: Down, b: Down, dx: number, dy: number): number =>
	a.half +
	b.half +
	AIR -
	Math.sqrt(
		apart2(a.s.x + dx - b.s.x, a.s.y + dy - b.s.y, a.ux, a.uy, b.ux, b.uy),
	);

// Every man's steps, a stretch of them each: moved where they are, a little at a
// time (each `yield`, some more of it done).
export function* stepsApart(
	men: readonly { who: number; his: HisSteps }[],
): Generator<undefined, void> {
	const all: Down[] = [];
	for (const { who, his } of men) {
		for (const s of his.steps) {
			all.push({
				s,
				who,
				till: (s.t1 < his.till ? s.t1 : his.till) + LEAVES,
				half: HALF_WIDE * his.height,
				ux: Math.cos(s.yaw) * TO_TOES * his.height,
				uy: Math.sin(s.yaw) * TO_TOES * his.height,
			});
		}
	}
	all.sort((a, b) => a.s.t0 - b.s.t0 || a.who - b.who || a.s.foot - b.s.foot);
	let down: Down[] = [];
	for (const [i, a] of all.entries()) {
		const { t0 } = a.s;
		down = down.filter((b) => b.till > t0);
		// (Set for his shot, his feet are where the shot has them.)
		if (a.till > t0 && !a.s.set) {
			const near = down.filter(
				(b) =>
					b.who !== a.who && (b.s.x - a.s.x) ** 2 + (b.s.y - a.s.y) ** 2 < 6.25,
			);
			let here = 0;
			for (const b of near) {
				here = Math.max(here, inIt(a, b, 0, 0));
			}
			if (here > AIR) {
				// (Nor onto his own other foot, down with it or next down.)
				const own = down.filter(
					(b) => b.who === a.who && b.s.foot !== a.s.foot,
				);
				for (let j = i + 1; j < all.length && all[j]!.s.t0 < a.till; j++) {
					const b = all[j]!;
					if (b.who === a.who) {
						if (b.s.foot !== a.s.foot) {
							own.push(b);
						}
						break;
					}
				}
				const was = own.map((b) => Math.max(0, inIt(a, b, 0, 0)));
				const cost = (x: number, y: number): number => {
					const d2 = x * x + y * y;
					if (d2 > MOST * MOST) {
						return Infinity;
					}
					let c = d2 / (OFF * OFF);
					for (const b of near) {
						const n = Math.max(0, inIt(a, b, x, y));
						c += (n * n) / (IN * IN);
					}
					own.forEach((b, k) => {
						const n = Math.max(0, inIt(a, b, x, y) - was[k]!);
						c += (n * n) / (IN * IN);
					});
					return c;
				};
				const to = nearestRoom(cost, cost(0, 0), LOOK, 3);
				a.s.x += to.x;
				a.s.y += to.y;
			}
		}
		down.push(a);
		if (i % 256 === 255) {
			yield;
		}
	}
}
