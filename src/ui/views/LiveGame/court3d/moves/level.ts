// HOW TALL A MAN CARRIES HIMSELF, going so. Bearing.ts is told how low a man is
// next to men going as fast (tellLow) and all of him goes by it: his hips, how
// far his chest is over, how bent his knees are. That is no taste of his. A man
// walking somewhere walks up tall; the same man at the same pace, pushing off
// or pulling up, is down in his legs, and the harder he pushes the further.
// So it is worked out from how he goes: his pace, how hard he gets going, pulls
// up or is pushed across, and how far round from the way he faces he goes -
// and what is each man's own comes on top of that, as many of them over it as
// under.
//
// (Off 227 men in two games, how low each was in every frame of him: this has
// their chests within 2 degrees and their hips within half an inch, stood, at
// a walk and flat out, setting off, stopping and cutting. In bearing.ts's own
// measure: about .3 of a foot at the hips for each, over 0 up taller.)

// By pace alone (ft/s), nothing pushing him.
const PACE = [0, 2, 4, 6, 9, 12, 15, 19] as const;
const BY_PACE = [0.05, -0.08, -0.01, -0.04, 0.2, 0.14, 0.07, -0.1] as const;
// By how hard he is pushed (ft/s a second), whichever way it is: getting
// going, pulling up, across.
const PUSH = [0, 3, 6, 10, 14] as const;
const GOING = [0, 0, -0.17, -0.4, -0.75] as const;
const STOPPING = [0, 0.04, 0.02, -0.27, -0.83] as const;
const ACROSS = [0, 0.05, -0.09, -0.41, -0.68] as const;
// (All of that from this pace on: ft/s.)
const PUSH_PACE = 4;
// WALKING SOMEWHERE, up straight: most of all at the first of these paces, none
// of it the second to either side - and none once he is pushed CALM hard.
const WALK = 0.9;
const WALK_PACE = [5, 3.2] as const;
const CALM = 8;
// (At a run already, a push across or back takes him less far down: this much
// back, a hard one, from the first of these paces to all of it by the second.)
const FAST = [9, 17] as const;
const FAST_ACROSS = 0.68;
const FAST_STOPPING = 0.1;
const FAST_PUSH = [2, 14] as const;
// (Side on to the way he goes, a little lower; backing off, about as he was.)
const SIDE = -0.1;
const SIDE_PACE = 3;

const along = (
	at: readonly number[],
	of: readonly number[],
	x: number,
): number => {
	const last = at.length - 1;
	if (x >= at[last]!) {
		return of[last]!;
	}
	let i = 1;
	while (x > at[i]!) {
		i++;
	}
	const u = Math.max(0, (x - at[i - 1]!) / (at[i]! - at[i - 1]!));
	return of[i - 1]! + (of[i]! - of[i - 1]!) * u;
};
const share = (x: number, [from, to]: readonly [number, number]): number =>
	Math.max(0, Math.min(1, (x - from) / (to - from)));

// HOW FAR HIS CHEST IS OVER for his pace alone, on top of what bearing.ts has
// for how tall he rides (degrees, over 0 further on): a walker's is up over
// his hips, a runner's out ahead of them, and bearing.ts, that has learnt all
// paces at once, evens that out. (Our men against those 227, both read off
// the same picture the same way, pushed as hard.)
const LEAN_PACE = [2, 4, 6, 8, 13, 18] as const;
const BY_LEAN = [0, -3, -2.7, 0, 2.3, 1.2] as const;
export const paceLean = (pace: number, ahead: number): number =>
	pace > LEAN_PACE[0]
		? along(LEAN_PACE, BY_LEAN, pace) * Math.max(0, ahead)
		: 0;
// SETTING OFF from slow, or back the way he came, he throws his chest down over
// his feet and stays down in it through his first steps, where a push as hard
// from a man already going doesn't: this much further, degrees, from the first
// of these pushes to all of it by the second - as much as SET_NEW of the pace
// he is getting to is `fresh` to him, and as he gets to PUSH_PACE.
const SET_LEAN = 6;
const SET_PUSH = [5, 11] as const;
const SET_NEW = 0.5;
export const setLean = (to: number, going: number, fresh: number): number =>
	SET_LEAN *
	share(going, SET_PUSH) *
	Math.min(1, fresh / SET_NEW) *
	Math.min(1, to / PUSH_PACE);

// How much taller than men going as fast mostly are, at `pace` (`most`, the
// more of what it was and what it will be), `ahead` of it the way he faces (1
// all of it, 0 side on, -1 back), pushed `going` on, `stopping` back and
// `across` (each 0 or over).
export const levelOf = (
	pace: number,
	most: number,
	ahead: number,
	going: number,
	stopping: number,
	across: number,
): number => {
	let low =
		along(PACE, BY_PACE, pace) +
		SIDE * (1 - Math.abs(ahead)) * Math.min(1, pace / SIDE_PACE);
	const push = Math.hypot(going, stopping, across);
	if (push < CALM && ahead > 0) {
		low +=
			WALK *
			Math.max(0, 1 - Math.abs(pace - WALK_PACE[0]) / WALK_PACE[1]) *
			(1 - push / CALM) *
			ahead;
	}
	if (push > 0) {
		const g = (going / push) ** 2;
		const s = (stopping / push) ** 2;
		const a = (across / push) ** 2;
		low +=
			Math.min(1, most / PUSH_PACE) *
				(g * along(PUSH, GOING, push) +
					s * along(PUSH, STOPPING, push) +
					a * along(PUSH, ACROSS, push)) +
			share(pace, FAST) *
				share(push, FAST_PUSH) *
				(FAST_ACROSS * a + FAST_STOPPING * s);
	}
	return low;
};
