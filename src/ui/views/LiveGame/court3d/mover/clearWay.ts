import { BALL_R, type Pt3 } from "../geometry.ts";

// PAST THE MEN IN ITS WAY. A man who throws a pass by himself lets it go from where a real
// one did, and one who catches it has it where a real one had it (see plays.ts): each of
// them picked by the way it goes and how quick he is, and by nobody between the two of
// them. Real passers look at who is there: round him, low by his hip, or up over him - so
// of all those places, the two that are most like it with the ball going clear of
// everybody on the way. (The staged pass is clear of them from where the game's own man
// lets it go - see passHands.ts -, and he was a foot or three from there: some seven times
// a game it went through a man, .6 in the NBA's tracking. 2027-01-01.)

// Everybody else on the floor as it goes by: looked at so many times on the way, each at
// (x, y) then, the top of his head `top` up.
export type InWay = {
	// How long it is in the air, s - off the floor on its way (`low`), when and where.
	air: number;
	low?: { at: number; x: number; y: number };
	looks: number;
	men: { xs: Float32Array; ys: Float32Array; top: number }[];
};
// (Nearer his middle than this, across the floor, it is through his arms: NBA passes at
// body height, 21 games - one in 120 within 2 ft, one in 35 within 3.)
export const CLEAR = 2.3;
// (His head and neck are this much narrower than his shoulders, and begin this far under
// the top of it. Over that by this much, it is over him.)
const HEAD_IN = 0.6;
const HEAD_LONG = 1.15;
const OVER_BY = 0.15;
// (Each so many feet short of clear, squared, as good as one unlike by 1: see plays.ts.)
const SHORT = 0.33;
const PULL = 32.2;

// How near it comes to any of them, from a to b (no nearer than CLEAR: that).
export const nearestBy = (a: Pt3, b: Pt3, way: InWay): number => {
	let near = CLEAR;
	const { air, low, looks, men } = way;
	for (let k = 0; k < looks; k++) {
		const s = (air * (k + 0.5)) / looks;
		const down = low !== undefined && s < low.at;
		const from = low && !down ? { x: low.x, y: low.y, z: BALL_R } : a;
		const to = low && down ? { x: low.x, y: low.y, z: BALL_R } : b;
		const long = low ? (down ? low.at : air - low.at) : air;
		const on = low && !down ? s - low.at : s;
		const u = long > 0 ? on / long : 0;
		const x = from.x + (to.x - from.x) * u;
		const y = from.y + (to.y - from.y) * u;
		const z =
			from.z + (to.z - from.z) * u + 0.5 * PULL * on * (long - on) - BALL_R;
		for (const m of men) {
			if (z > m.top + OVER_BY) {
				continue;
			}
			const dx = m.xs[k]! - x;
			const dy = m.ys[k]! - y;
			const d = dx * dx + dy * dy;
			const room = z > m.top - HEAD_LONG ? HEAD_IN : 0;
			if (d < (near - room) * (near - room)) {
				near = Math.sqrt(d) + room;
			}
		}
	}
	return near;
};
const shortBy = (near: number): number => ((CLEAR - near) / SHORT) ** 2;

// The two of them: where he lets it go, where the other has it. (`at`: it is there, as
// drawn.)
type End<T> = { is: T; at: Pt3; unlike: number };
// (The likeliest so many of the one end tried with all of the other.)
const TRIED = 10;
export const clearOf = <T>(
	lets: readonly End<T>[],
	takes: readonly End<T>[],
	way: InWay,
): readonly [T, T] => {
	const costs = (a: End<T>, b: End<T>) =>
		a.unlike + b.unlike + shortBy(nearestBy(a.at, b.at, way));
	const likest = (all: readonly End<T>[]) =>
		all.reduce((m, e) => (e.unlike < m.unlike ? e : m));
	const [a0, b0] = [likest(lets), likest(takes)];
	let best: readonly [T, T] = [a0.is, b0.is];
	let least = costs(a0, b0);
	const tryAll = (
		ones: readonly End<T>[],
		others: readonly End<T>[],
		one: End<T>,
		cost: (x: End<T>, y: End<T>) => number,
		pair: (x: End<T>, y: End<T>) => readonly [T, T],
	) => {
		const first = ones
			.map((x) => ({ x, c: cost(x, one) }))
			.sort((p, q) => p.c - q.c)
			.slice(0, TRIED);
		for (const { x } of first) {
			for (const y of others) {
				if (x.unlike + y.unlike < least) {
					const c = cost(x, y);
					if (c < least) {
						least = c;
						best = pair(x, y);
					}
				}
			}
		}
	};
	tryAll(lets, takes, b0, costs, (x, y) => [x.is, y.is]);
	tryAll(
		takes,
		lets,
		a0,
		(x, y) => costs(y, x),
		(x, y) => [y.is, x.is],
	);
	return best;
};
