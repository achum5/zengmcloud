// HOW HEAVY EACH OF THEM IS, and what that does wherever two men meet.
//
// A man is as heavy as he is listed (see courtRatings.ts in worker/util: kept
// with the game, so every device has him the same) - what he is drawn as, too
// (see mass.ts). Two men into each other push each other alike, so each gives
// way, tips and is knocked back by as much less as he is the heavier of them;
// and what it takes to get going, pull up or turn goes by it (momentum.ts).
//
// (A game from before it was kept: by how tall and how strong he is.)
import type { CourtRatings } from "./ratings.ts";

export const TYPICAL_LB = 215;
const TYPICAL_IN = 79;

export const poundsOf = (
	r: CourtRatings & { weight?: number },
	inches: number,
): number => {
	if (r.weight !== undefined && r.weight > 0) {
		return r.weight;
	}
	const tall = inches / TYPICAL_IN;
	return TYPICAL_LB * tall * tall * (0.8 + 0.004 * (r.stre ?? 50));
};

type Weighed = { gaits?: ReadonlyMap<number, { pounds?: number }> };
export const weighs = (tl: Weighed, pid: number): number =>
	tl.gaits?.get(pid)?.pounds ?? TYPICAL_LB;

// Of the two of them being moved off each other, or tipped onto each other, how
// much of it is `a`'s: the lighter of them the more - and the more
// of it he has to give, or the harder he is at it (`ka`, `kb`).
export const givesWay = (
	tl: Weighed,
	a: number,
	b: number,
	ka = 1,
	kb = 1,
): number => {
	const x = ka * weighs(tl, b);
	return x / (x + kb * weighs(tl, a));
};
