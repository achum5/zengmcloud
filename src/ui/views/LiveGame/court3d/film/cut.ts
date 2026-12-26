import type { Limb, Skeleton, V3 } from "../poses.ts";
import { armSent } from "./throw.ts";

// FROM ONE MOVE INTO THE NEXT, HIS ARMS AND LEGS FROM WHERE THEY WERE. A ball
// caught and put on the floor, a dribble into a spin, a landing into a box out:
// each has his hands and his feet somewhere of its own, and what he comes out of
// eased away is only that move as it is by itself - not his hands on the ball he
// had, nor his feet where they were on the floor. So how far each limb is off
// where the one before had it, the very moment it changes, goes on with him and is
// gone a moment later: nothing of his is ever anywhere else all at once.

// Over this long (ms) - a hand of his on the ball it puts on the floor, as long as
// it is on it, no longer than this.
export const CUT_MS = 200;
export const CUT_DRIBBLE = 450;
// (Under this it is no more than he does himself in a moment: feet.)
const NONE = 0.03;

const LIMBS = ["armR", "armL", "legR", "legL"] as const;
type Gone = { end: V3; mid: V3 };
export type CutBy = {
	limbs: (Gone | undefined)[];
	ball?: V3;
};
const less = (a: V3, b: V3): V3 => ({
	f: a.f - b.f,
	s: a.s - b.s,
	u: a.u - b.u,
});
const size = (a: V3) => Math.sqrt(a.f * a.f + a.s * a.s + a.u * a.u);

// How far off he was the moment before from how he is the moment after (each limb
// off its own shoulder or hip; the ball in his hands, if it was and is).
export const cutBy = (
	was: Skeleton,
	is: Skeleton,
	ball?: readonly [was: V3, is: V3],
): CutBy | undefined => {
	let any = false;
	const limbs = LIMBS.map((k) => {
		const a = was[k];
		const b = is[k];
		const end = less(less(a.end, a.root), less(b.end, b.root));
		const mid = less(less(a.mid, a.root), less(b.mid, b.root));
		if (size(end) < NONE && size(mid) < NONE) {
			return undefined;
		}
		any = true;
		return { end, mid };
	});
	const by = ball && less(ball[0], ball[1]);
	const moved = by && size(by) >= NONE ? by : undefined;
	return any || moved ? { limbs, ...(moved && { ball: moved }) } : undefined;
};

const limbOn = (l: Limb, g: Gone | undefined, w: number): Limb =>
	!g || w <= 0
		? l
		: armSent(l, { f: g.end.f * w, s: g.end.s * w, u: g.end.u * w }, 0, {
				f: l.mid.f - l.root.f + g.mid.f * w,
				s: l.mid.s - l.root.s + g.mid.s * w,
				u: l.mid.u - l.root.u + g.mid.u * w,
			});
// (`w`: how much of it there still is, right arm, left arm, legs.)
export const cutOn = (
	sk: Skeleton,
	{ limbs }: CutBy,
	w: readonly [number, number, number],
): Skeleton => ({
	...sk,
	armR: limbOn(sk.armR, limbs[0], w[0]),
	armL: limbOn(sk.armL, limbs[1], w[1]),
	legR: limbOn(sk.legR, limbs[2], w[2]),
	legL: limbOn(sk.legL, limbs[3], w[2]),
});
